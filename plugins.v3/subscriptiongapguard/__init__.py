"""订阅缺集哨兵 —— MoviePilot V3 订阅缺集巡检与保守自愈插件。

插件按定时周期读取媒体服务器实际季集，与 MoviePilot 普通电视剧订阅的 note、
lack_episode、total_episode 对账。支持的媒体服务器类型由运行时服务目录决定，
当前覆盖 Emby 与飞牛影视。首次或不足稳定次数时只推送差异报告；连续多次出现
同一差异后，插件才会把 note 修正到媒体库实际库存，并触发一次手动订阅搜索。

边界：插件只处理活动电视剧订阅，不处理订阅历史，不删文件，不删除种子，不直接
修改媒体服务器。自动修复会改写订阅 note 与 lack_episode，因此默认要求连续两次
检出同一问题。
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from apscheduler.triggers.cron import CronTrigger
from pydantic import BaseModel

try:
    from fastapi import Body

    _BODY_DEFAULT = Body(default=None)
except Exception:  # pragma: no cover - documentation/offline import compatibility
    _BODY_DEFAULT = None  # type: ignore[assignment]

from app.chain.mediaserver import MediaServerChain
from app.chain.subscribe import SubscribeChain
from app.db.oper.subscribe import SubscribeOper
from app.sdk.config import settings
from app.sdk.logging import logger
from app.sdk.plugin import _PluginBase
from app.sdk.services import MediaServerHelper
from app.schemas.types import MessageType

from .autoupdate import DEFAULT_REPO_URL, check_and_update
from .core import (
    build_repair_payload,
    compute_gap,
    expected_episodes,
    fingerprint,
    format_episodes,
    normalize_title,
    normalize_year,
    parse_episode_numbers,
    season_episodes,
    to_int,
)


class Response(BaseModel):
    """插件 API 响应，避免 FastAPI 路由注册失败。"""

    success: bool = True
    message: str = ""
    data: Any = None


class SubscriptionGapGuard(_PluginBase):
    """定时巡检媒体库与 MoviePilot 订阅事实差异的 V3 插件。"""

    plugin_name = "订阅缺集哨兵"
    plugin_desc = "定时比较媒体服务器实际季集与 MoviePilot 订阅进度，先报告，确认稳定后保守修复并补搜。"
    plugin_icon = "clean.png"
    plugin_version = "1.1.0"
    plugin_author = "Community Contributor"
    plugin_config_prefix = "subscriptiongapguard_"
    plugin_order = 93
    auth_level = 1
    system_version = ">=3.2.14"

    _server_types = frozenset({"emby", "trimemedia", "Emby", "TrimeMedia"})

    _enabled: bool = False
    _cron: str = "10 3 * * *"
    _media_servers: List[str] = []
    _library_names: List[str] = []
    _stable_cycles: int = 2
    _auto_repair: bool = True
    _auto_search: bool = True
    _include_states: List[str] = ["N", "R"]
    _max_series: int = 500
    _max_episodes: int = 5000
    _min_false_present: int = 1
    _notify_no_issue: bool = False
    _dry_run: bool = False
    _auto_update: bool = False
    _update_repo: str = DEFAULT_REPO_URL
    _update_cron: str = "30 4 * * *"
    _cfg: Dict[str, Any] = {}

    def __init__(self) -> None:
        super().__init__()
        self._cfg = {}
        self._last_report: Dict[str, Any] = {}

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    def _effective_config(self) -> Dict[str, Any]:
        cfg: Dict[str, Any] = {}
        getter = getattr(self, "get_config", None)
        if callable(getter):
            try:
                persisted = getter()
                if isinstance(persisted, dict):
                    cfg.update(persisted)
            except Exception as error:  # noqa: BLE001
                logger.debug(f"订阅缺集哨兵读取配置失败：{error}")
        if self._cfg:
            cfg.update(self._cfg)
        return cfg

    @staticmethod
    def _as_list(value: Any) -> List[str]:
        if isinstance(value, list):
            return [str(item).strip() for item in value if str(item).strip()]
        if isinstance(value, str):
            return [item.strip() for item in value.replace("\n", ",").split(",") if item.strip()]
        return []

    def init_plugin(self, config: Optional[Dict[str, Any]] = None) -> None:
        self._cfg = dict(config or {})
        cfg = self._effective_config()
        self._enabled = bool(cfg.get("enabled", False))
        self._cron = str(cfg.get("cron") or "10 3 * * *").strip() or "10 3 * * *"
        self._media_servers = self._as_list(cfg.get("media_servers"))
        self._library_names = self._as_list(cfg.get("library_names"))
        self._stable_cycles = max(1, to_int(cfg.get("stable_cycles")) or 2)
        self._auto_repair = bool(cfg.get("auto_repair", True))
        self._auto_search = bool(cfg.get("auto_search", True))
        states = self._as_list(cfg.get("include_states")) or ["N", "R"]
        self._include_states = [item.upper() for item in states]
        self._max_series = max(1, to_int(cfg.get("max_series")) or 500)
        self._max_episodes = max(1, to_int(cfg.get("max_episodes")) or 5000)
        self._min_false_present = max(1, to_int(cfg.get("min_false_present")) or 1)
        self._notify_no_issue = bool(cfg.get("notify_no_issue", False))
        self._dry_run = bool(cfg.get("dry_run", False))
        self._auto_update = bool(cfg.get("auto_update", False))
        self._update_repo = str(cfg.get("update_repo") or DEFAULT_REPO_URL).strip() or DEFAULT_REPO_URL
        self._update_cron = str(cfg.get("update_cron") or "30 4 * * *").strip() or "30 4 * * *"
        stored = self.get_data("last_report")
        self._last_report = stored if isinstance(stored, dict) else {}

    def get_state(self) -> bool:
        return self._enabled

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        return []

    def stop_service(self) -> None:
        """The plugin has no background threads; stop only flips runtime state."""
        self._enabled = False

    def get_service(self) -> List[Dict[str, Any]]:
        if not self._enabled and not self._auto_update:
            return []
        services: List[Dict[str, Any]] = []
        if self._enabled and self._cron:
            try:
                trigger = CronTrigger.from_crontab(self._cron)
                services.append(
                    {
                        "id": self.__class__.__name__,
                        "name": "订阅缺集巡检",
                        "trigger": trigger,
                        "func": self.scan_job,
                        "kwargs": {},
                    }
                )
            except Exception as error:  # noqa: BLE001
                logger.error(f"订阅缺集哨兵定时配置错误：{error}")
        if self._auto_update and self._update_cron:
            try:
                update_trigger = CronTrigger.from_crontab(self._update_cron)
                services.append(
                    {
                        "id": f"{self.__class__.__name__}_AutoUpdate",
                        "name": "订阅缺集哨兵-自动更新",
                        "trigger": update_trigger,
                        "func": self.run_auto_update,
                        "kwargs": {},
                    }
                )
            except Exception as error:  # noqa: BLE001
                logger.error(f"订阅缺集哨兵自动更新周期错误：{error}")
        return services

    def run_auto_update(self, manual: bool = False) -> Dict[str, Any]:
        """检查仓库版本，必要时调用宿主接口更新本插件。"""
        result = check_and_update(
            plugin_id=self.__class__.__name__,
            current_version=self.plugin_version,
            repo_url=self._update_repo,
            mp_domain=settings.MP_DOMAIN() or "",
            api_token=settings.API_TOKEN or "",
            logger=logger,
            tag="[订阅缺集哨兵/自动更新] ",
        )
        if manual:
            try:
                self.post_message(
                    mtype=MessageType.Plugin,
                    title="【订阅缺集哨兵】自动更新",
                    text=(
                        f"本地版本 {result['local']}，仓库版本 {result['remote'] or '-'}；"
                        f"{'已触发更新' if result['updated'] else result['message']}"
                    ),
                )
            except Exception as error:  # noqa: BLE001
                logger.warning(f"订阅缺集哨兵自动更新通知失败：{error}")
        return result

    # ------------------------------------------------------------------
    # Form / page / API
    # ------------------------------------------------------------------
    @staticmethod
    def _supported_type(value: Any) -> bool:
        return str(value or "").strip() in SubscriptionGapGuard._server_types

    @classmethod
    def _server_options(cls) -> List[Dict[str, str]]:
        options: List[Dict[str, str]] = []
        try:
            services = MediaServerHelper().get_services() or {}
        except Exception:  # noqa: BLE001
            services = {}
        for name, info in services.items():
            if name and cls._supported_type(getattr(info, "type", None)):
                options.append({"title": str(name), "value": str(name)})
        return options

    def get_form(self) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        server_options = self._server_options()
        state_options = [
            {"title": "N-新建", "value": "N"},
            {"title": "R-订阅中", "value": "R"},
            {"title": "P-待定", "value": "P"},
        ]
        form = [
            {
                "component": "VForm",
                "content": [
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "enabled",
                                            "label": "启用插件",
                                            "color": "primary",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "cron",
                                            "label": "巡检周期（5 位 cron）",
                                            "hint": "默认每天 03:10；例如 0 */6 * * * 表示每 6 小时。",
                                            "persistentHint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {
                                            "model": "media_servers",
                                            "label": "检查的媒体服务器",
                                            "items": server_options,
                                            "multiple": True,
                                            "hint": "可选 Emby 与飞牛影视；留空表示检查全部已启用的受支持服务。",
                                            "persistentHint": True,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "library_names",
                                            "label": "媒体库名称（可选）",
                                            "placeholder": "电视剧,动漫",
                                            "hint": "多个名称用逗号分隔；留空表示扫描所有电视剧库。",
                                            "persistentHint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "stable_cycles",
                                            "label": "稳定次数",
                                            "type": "number",
                                            "hint": "同一问题连续出现 N 次后才自动修复。",
                                            "persistentHint": True,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {
                                            "model": "include_states",
                                            "label": "处理的订阅状态",
                                            "items": state_options,
                                            "multiple": True,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "min_false_present",
                                            "label": "最少误记集数",
                                            "type": "number",
                                            "hint": "少于该数量的差异不触发修复。",
                                            "persistentHint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "auto_repair",
                                            "label": "允许自动修复订阅进度",
                                            "color": "warning",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "auto_search",
                                            "label": "修复后触发订阅搜索",
                                            "color": "primary",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "notify_no_issue",
                                            "label": "无问题时也通知",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "max_series",
                                            "label": "单次最多扫描剧集数",
                                            "type": "number",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "max_episodes",
                                            "label": "单订阅最多检查集数",
                                            "type": "number",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "auto_update",
                                            "label": "自动更新插件",
                                            "color": "primary",
                                            "hint": "开启后按检查周期比对仓库版本，发现新版本时自动重装本插件。",
                                            "persistentHint": True,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "update_cron",
                                            "label": "更新检查周期（5 位 cron）",
                                            "placeholder": "30 4 * * *",
                                            "hint": "默认每天 04:30 检查一次。",
                                            "persistentHint": True,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "update_repo",
                                            "label": "插件仓库地址",
                                            "hint": "自动更新使用的 GitHub 仓库地址。",
                                            "persistentHint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VAlert",
                        "props": {"type": "warning", "variant": "tonal"},
                        "text": (
                            "自动修复会改写订阅 note 与 lack_episode，并可能重新下载已下载但未入库的集。"
                            "插件默认要求同一差异连续出现两次，且只处理活动电视剧订阅，不处理订阅历史。"
                        ),
                    },
                ],
            }
        ]
        defaults = {
            "enabled": self._enabled,
            "cron": self._cron,
            "media_servers": self._media_servers,
            "library_names": self._library_names,
            "stable_cycles": self._stable_cycles,
            "auto_repair": self._auto_repair,
            "auto_search": self._auto_search,
            "include_states": self._include_states,
            "max_series": self._max_series,
            "max_episodes": self._max_episodes,
            "min_false_present": self._min_false_present,
            "notify_no_issue": self._notify_no_issue,
            "dry_run": self._dry_run,
            "auto_update": self._auto_update,
            "update_repo": self._update_repo,
            "update_cron": self._update_cron,
        }
        return form, defaults

    def get_api(self) -> List[Dict[str, Any]]:
        plugin_id = self.__class__.__name__
        return [
            {
                "path": "/status",
                "endpoint": self.api_status,
                "methods": ["GET"],
                "auth": "bear",
                "summary": "读取最近一次巡检报告",
            },
            {
                "path": "/scan",
                "endpoint": self.api_scan,
                "methods": ["POST"],
                "auth": "bear",
                "summary": "立即执行巡检；默认 dry_run",
            },
        ]

    def api_status(self) -> Response:
        return Response(success=True, data=self._last_report or {"message": "尚未执行巡检"})

    def api_scan(self, payload: Optional[dict] = _BODY_DEFAULT) -> Response:
        if not self._enabled:
            return Response(success=False, message="插件未启用")
        body = payload if isinstance(payload, dict) else {}
        dry_run = body.get("dry_run")
        if not isinstance(dry_run, bool):
            dry_run = True
        notify = bool(body.get("notify", True))
        report = self.run_scan(dry_run=dry_run, send_notification=notify)
        return Response(success=True, message="巡检完成", data=report)

    def get_page(self) -> List[Dict[str, Any]]:
        plugin_id = self.__class__.__name__
        report = self._last_report or {"message": "尚未执行巡检"}
        summary = str(report.get("summary") or "暂无摘要")
        detail = str(report.get("text") or "暂无明细")
        return [
            {
                "component": "VAlert",
                "props": {"type": "info", "variant": "tonal", "title": "最近巡检摘要", "text": summary},
            },
            {
                "component": "VRow",
                "content": [
                    {
                        "component": "VCol",
                        "props": {"cols": 12},
                        "content": [
                            {
                                "component": "VBtn",
                                "text": "只读巡检",
                                "props": {"color": "primary", "variant": "tonal", "prependIcon": "mdi-magnify"},
                                "events": {
                                    "click": {
                                        "api": f"plugin/{plugin_id}/scan",
                                        "method": "post",
                                        "params": {"dry_run": True},
                                    }
                                },
                            },
                            {
                                "component": "VBtn",
                                "text": "执行修复",
                                "props": {"color": "warning", "variant": "tonal", "prependIcon": "mdi-auto-fix"},
                                "events": {
                                    "click": {
                                        "api": f"plugin/{plugin_id}/scan",
                                        "method": "post",
                                        "params": {"dry_run": False},
                                    }
                                },
                            },
                        ],
                    }
                ],
            },
            {
                "component": "VTextarea",
                "props": {
                    "modelValue": detail,
                    "label": "巡检明细",
                    "readonly": True,
                    "rows": 16,
                    "autoGrow": True,
                },
            },
        ]

    # ------------------------------------------------------------------
    # Scanning
    # ------------------------------------------------------------------
    def scan_job(self, event: Any = None) -> None:
        if not self._enabled:
            return
        report = self.run_scan(dry_run=self._dry_run, send_notification=True)
        if report.get("error_count"):
            logger.warning(f"订阅缺集哨兵完成巡检，但有 {report['error_count']} 条错误：{report.get('errors')}")

    @staticmethod
    def _source_value(source: Any) -> Optional[str]:
        if source is None:
            return None
        return str(getattr(source, "value", source)).strip().lower() or None

    def _selected_services(self) -> List[Tuple[str, str]]:
        services = MediaServerHelper().get_services() or {}
        selected = set(self._media_servers)
        result: List[Tuple[str, str]] = []
        for name, info in services.items():
            if not name or not self._supported_type(getattr(info, "type", None)):
                continue
            if selected and name not in selected:
                continue
            result.append((str(name), str(getattr(info, "type", "") or "")))
        return result

    def _library_selected(self, library: Any) -> bool:
        if not self._library_names:
            library_type = str(getattr(library, "type", "") or "").strip().lower()
            return library_type in {"tv", "电视剧", "tvshows", "shows"}
        name = str(getattr(library, "name", "") or "")
        return name in self._library_names

    def _subscription_matches_item(self, subscribe: Any, item: Any) -> Tuple[bool, str]:
        source = self._source_value(getattr(item, "media_source", None))
        item_id = str(getattr(item, "media_id", "") or "").strip()
        identity_pairs = [
            ("themoviedb", getattr(subscribe, "tmdbid", None)),
            ("imdb", getattr(subscribe, "imdbid", None)),
            ("tvdb", getattr(subscribe, "tvdbid", None)),
            ("douban", getattr(subscribe, "doubanid", None)),
            ("bangumi", getattr(subscribe, "bangumiid", None)),
        ]
        if source and item_id:
            for expected_source, value in identity_pairs:
                if value is None or str(value).strip() in {"", "0"}:
                    continue
                if source == expected_source and item_id == str(value).strip():
                    return True, "媒体ID"

        sub_title = normalize_title(getattr(subscribe, "name", None))
        item_title = normalize_title(getattr(item, "title", None) or getattr(item, "original_title", None))
        if not sub_title or sub_title != item_title:
            return False, ""
        sub_year = normalize_year(getattr(subscribe, "year", None))
        item_year = normalize_year(getattr(item, "year", None))
        if sub_year and item_year and sub_year != item_year:
            return False, ""
        return True, "标题年份"

    def _iter_series(self) -> Tuple[List[Dict[str, Any]], List[str]]:
        series: List[Dict[str, Any]] = []
        errors: List[str] = []
        chain = MediaServerChain()
        for server_name, server_type in self._selected_services():
            try:
                libraries = chain.librarys(server=server_name) or []
            except Exception as error:  # noqa: BLE001
                errors.append(f"{server_name}: 读取媒体库失败 {error}")
                continue
            for library in libraries:
                if not self._library_selected(library):
                    continue
                library_id = str(getattr(library, "item_id", None) or getattr(library, "id", "") or "")
                if not library_id:
                    continue
                try:
                    items = list(
                        chain.items(server=server_name, library_id=library_id) or []
                    )
                except Exception as error:  # noqa: BLE001
                    errors.append(f"{server_name}/{getattr(library, 'name', '未知')}: 列举条目失败 {error}")
                    continue
                for item in items:
                    if not item:
                        continue
                    item_type = str(getattr(item, "item_type", "") or "").strip().lower()
                    if item_type not in {"series", "tv", "show", "电视剧", "剧集"}:
                        continue
                    item_id = str(getattr(item, "item_id", "") or "")
                    if not item_id:
                        continue
                    try:
                        season_infos = chain.episodes(
                            server=server_name, item_id=item_id
                        ) or []
                    except Exception as error:  # noqa: BLE001
                        errors.append(
                            f"{server_name}/{getattr(item, 'title', '未知')}: 读取分集失败 {error}"
                        )
                        continue
                    series.append(
                        {
                            "server": server_name,
                            "server_type": server_type,
                            "library": str(getattr(library, "name", "") or ""),
                            "item": item,
                            "seasons": season_episodes(season_infos),
                        }
                    )
                    if len(series) >= self._max_series:
                        return series, errors
        return series, errors

    def _send_report(self, report: Dict[str, Any]) -> None:
        issues = report.get("issues") or []
        if not issues and not self._notify_no_issue:
            return
        title = "订阅缺集巡检"
        if issues:
            title = f"订阅缺集巡检：发现 {len(issues)} 个异常"
        text = str(report.get("text") or "")
        try:
            self.post_message(mtype=MessageType.Plugin, title=title, text=text)
        except Exception as error:  # noqa: BLE001
            logger.error(f"订阅缺集哨兵发送通知失败：{error}")

    def run_scan(self, dry_run: bool = False, send_notification: bool = True) -> Dict[str, Any]:
        if not self._enabled and not dry_run:
            return {"error": "插件未启用", "issues": [], "text": "插件未启用"}

        state_value = self.get_data("issue_state")
        state: Dict[str, Any] = state_value if isinstance(state_value, dict) else {}
        series, errors = self._iter_series()
        subscribes = SubscribeOper().list() or []

        issues: List[Dict[str, Any]] = []
        scanned_subscriptions = 0
        now_text = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        for subscribe in subscribes:
            if str(getattr(subscribe, "type", "") or "").upper() not in {"TV", "电视剧"}:
                continue
            state_code = str(getattr(subscribe, "state", "") or "").upper()
            if self._include_states and state_code not in self._include_states:
                continue

            matches: List[Tuple[Dict[str, Any], str]] = []
            for entry in series:
                matched, confidence = self._subscription_matches_item(subscribe, entry["item"])
                if matched:
                    matches.append((entry, confidence))
            if not matches:
                continue

            season = to_int(getattr(subscribe, "season", None)) or 1
            actual_by_server: Dict[str, set] = {}
            for entry, _confidence in matches:
                actual = set(entry["seasons"].get(season) or set())
                if actual:
                    actual_by_server[entry["server"]] = actual
            if not actual_by_server:
                continue
            scanned_subscriptions += 1

            actual: set = set()
            for episodes in actual_by_server.values():
                actual |= episodes
            note = parse_episode_numbers(getattr(subscribe, "note", None))
            expected = expected_episodes(
                getattr(subscribe, "start_episode", None),
                getattr(subscribe, "total_episode", None),
                self._max_episodes,
            )
            if not expected:
                continue
            gap = compute_gap(
                note=note,
                actual=actual,
                expected=expected,
                host_lack=getattr(subscribe, "lack_episode", None),
                min_false_present=self._min_false_present,
            )
            if not gap:
                continue

            sid = to_int(getattr(subscribe, "id", None))
            if sid is None:
                continue
            servers = sorted(actual_by_server)
            fp = fingerprint(
                ",".join(servers),
                sid,
                season,
                gap["false_present"],
            )
            record = state.get(fp) if isinstance(state.get(fp), dict) else {}
            count = int(record.get("count") or 0) + 1
            repaired_once = bool(record.get("repaired_once"))
            record.update(
                {
                    "count": count,
                    "first_seen": record.get("first_seen") or now_text,
                    "last_seen": now_text,
                    "subscription_id": sid,
                    "title": str(getattr(subscribe, "name", "") or ""),
                }
            )

            action = f"观察 {count}/{self._stable_cycles}，暂不修复"
            repair_error = ""
            if dry_run:
                action = "只读巡检，未修复"
            elif not self._auto_repair:
                action = "自动修复已关闭，仅报告"
            elif repaired_once:
                action = "已自动修复过但仍检出差异，请人工检查"
            elif count >= self._stable_cycles:
                payload = build_repair_payload(note, actual, expected, gap)
                payload["state"] = "R"
                payload["last_update"] = now_text
                priority = getattr(subscribe, "episode_priority", None)
                if isinstance(priority, dict):
                    false_present = set(gap["false_present"])
                    payload["episode_priority"] = {
                        key: value
                        for key, value in priority.items()
                        if to_int(key) not in false_present
                    }
                try:
                    SubscribeOper().update(sid, payload)
                    if self._auto_search:
                        SubscribeChain().search(sid=sid, manual=True)
                    record["repaired_once"] = True
                    record["repaired_at"] = now_text
                    action = "已修正订阅进度并触发补搜"
                except Exception as error:  # noqa: BLE001
                    repair_error = str(error)
                    action = f"自动修复失败：{error}"

            state[fp] = record
            issues.append(
                {
                    "subscription_id": sid,
                    "title": str(getattr(subscribe, "name", "") or ""),
                    "season": season,
                    "servers": servers,
                    "server": servers[0],
                    "libraries": sorted({entry["library"] for entry, _ in matches}),
                    "item_ids": sorted(
                        {str(getattr(entry["item"], "item_id", "") or "") for entry, _ in matches}
                    ),
                    "confidence": matches[0][1],
                    "false_present": gap["false_present"],
                    "actual_missing_count": gap["actual_missing_count"],
                    "host_lack": gap["host_lack"],
                    "action": action,
                    "repair_error": repair_error,
                    "fingerprint": fp,
                }
            )

        active_fingerprints = {issue["fingerprint"] for issue in issues}
        for key in list(state.keys()):
            if key not in active_fingerprints:
                state.pop(key, None)

        lines = [
            f"扫描媒体库剧集：{len(series)}",
            f"匹配订阅：{scanned_subscriptions}",
            f"发现异常：{len(issues)}",
        ]
        if errors:
            lines.append(f"读取错误：{len(errors)}")
            lines.extend(f"- {error}" for error in errors[:10])
        for index, issue in enumerate(issues[:30], start=1):
            server_text = "+".join(issue["servers"])
            library_text = ",".join(issue["libraries"])
            lines.append(
                f"{index}. {issue['title']} S{issue['season']}（订阅 {issue['subscription_id']}，"
                f"{server_text}/{library_text}）"
            )
            lines.append(
                f"   note 误记存在：E{format_episodes(issue['false_present'])}"
            )
            lines.append(
                f"   媒体库实际共缺 {issue['actual_missing_count']} 集；MP lack_episode={issue['host_lack']}；"
                f"匹配方式={issue['confidence']}"
            )
            lines.append(f"   处理：{issue['action']}")
        if len(issues) > 30:
            lines.append(f"……另有 {len(issues) - 30} 条，详见 status 接口。")

        report: Dict[str, Any] = {
            "generated_at": now_text,
            "dry_run": dry_run,
            "summary": (
                f"扫描 {len(series)} 部剧集，匹配 {scanned_subscriptions} 条订阅，"
                f"发现 {len(issues)} 个异常，错误 {len(errors)} 条"
            ),
            "issues": issues,
            "errors": errors,
            "error_count": len(errors),
            "text": "\n".join(lines),
        }
        self._last_report = report
        self.save_data("last_report", report)
        self.save_data("issue_state", state)
        if send_notification:
            self._send_report(report)
        return report
