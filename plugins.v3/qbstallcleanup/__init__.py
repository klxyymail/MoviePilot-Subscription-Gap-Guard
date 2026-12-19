"""QB 种子自动清理 —— MoviePilot V3 插件。

把独立脚本 ``qb_stall_cleanup.py`` 的 qBittorrent 清理规则移植为 MoviePilot 插件：
插件复用 MoviePilot 已配置的 qBittorrent 下载器，不再保存任何站点地址或访问令牌。

规则：
* A 进度 0%、添加超过设定小时数、处于停滞/排队状态或下载速度为 0 -> 删除任务并删文件；
* B 进度未满 100% 且添加超过设定小时数 -> 删除任务并删文件；
* C 状态为 missingFiles 且添加超过设定小时数 -> 删除任务并删文件；
* D 带「已整」标签、进度 100%、做种达到设定小时数且上传速度低于阈值 -> 删除任务并删文件。

保护：
* 带 HR / H&R / 保种 / 做种 等保护标签的任务一律不删；
* 进度 100% 但不带「已整」标签的做种任务不删；
* 未完成的「已整」任务不删。
"""

from __future__ import annotations

import threading
import time
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from apscheduler.triggers.cron import CronTrigger

from app.sdk.config import settings
from app.sdk.logging import logger
from app.sdk.plugin import _PluginBase
from app.sdk.scheduler import add_plugin_once_job
from app.sdk.services import DownloaderHelper
from app.schemas.types import MessageType

from .autoupdate import DEFAULT_REPO_URL, check_and_update
from .core import (
    DEFAULT_CRON,
    DEFAULT_DONE_HOURS,
    DEFAULT_DONE_PROTECT_TAGS,
    DEFAULT_PROTECT_TAGS,
    DEFAULT_STALL_HOURS,
    DEFAULT_YIZHENG_HOURS,
    DEFAULT_YIZHENG_KBPS,
    build_plan,
    format_line,
    parse_tags,
    summarize,
    to_float,
)


class QBStallCleanup(_PluginBase):
    """定时清理 qBittorrent 停滞、超时未完成与低上传做种任务的插件。"""

    plugin_name = "QB种子自动清理"
    plugin_desc = "按进度、添加时长、任务状态、速度与「已整」做种时长清理 qBittorrent 停滞/超时种子；支持标签保护、试运行、通知与自动更新。"
    plugin_icon = "Qbittorrent_A.png"
    plugin_version = "1.1.0"
    plugin_author = "klxyymail"
    author_url = "https://github.com/klxyymail"
    plugin_config_prefix = "qbstallcleanup_"
    plugin_order = 30
    auth_level = 1
    system_version = ">=3.2.9"

    LOG_TAG = "[QB种子自动清理] "

    _auto_update = False
    _update_repo = DEFAULT_REPO_URL
    _update_cron = "30 4 * * *"

    _enabled = False
    _onlyonce = False
    _notify = True
    _dry_run = False
    _cron = DEFAULT_CRON
    _downloaders: List[str] = []
    _stall_hours = DEFAULT_STALL_HOURS
    _done_hours = DEFAULT_DONE_HOURS
    _yizheng_hours = DEFAULT_YIZHENG_HOURS
    _yizheng_kbps = DEFAULT_YIZHENG_KBPS
    _protect_tags: Tuple[str, ...] = DEFAULT_PROTECT_TAGS
    _done_protect_tags: Tuple[str, ...] = DEFAULT_DONE_PROTECT_TAGS
    _last_report: Dict[str, Any] = {}

    def __init__(self) -> None:
        super().__init__()
        self._lock = threading.RLock()
        self._last_report = {}

    # ------------------------------------------------------------------
    # 生命周期
    # ------------------------------------------------------------------
    def init_plugin(self, config: Optional[Dict[str, Any]] = None) -> None:
        """读取配置并注册「立即运行一次」的一次性任务。"""
        config = dict(config or {})
        self._enabled = bool(config.get("enabled", False))
        self._notify = bool(config.get("notify", True))
        self._dry_run = bool(config.get("dry_run", False))
        self._cron = str(config.get("cron") or DEFAULT_CRON).strip() or DEFAULT_CRON
        self._downloaders = self._as_list(config.get("downloaders"))
        self._stall_hours = max(to_float(config.get("stall_hours"), DEFAULT_STALL_HOURS), 0.0)
        self._done_hours = max(to_float(config.get("done_hours"), DEFAULT_DONE_HOURS), 0.0)
        self._yizheng_hours = max(to_float(config.get("yizheng_hours"), DEFAULT_YIZHENG_HOURS), 0.0)
        self._yizheng_kbps = max(to_float(config.get("yizheng_kbps"), DEFAULT_YIZHENG_KBPS), 0.0)
        self._protect_tags = parse_tags(config.get("protect_tags")) or DEFAULT_PROTECT_TAGS
        self._done_protect_tags = parse_tags(config.get("done_protect_tags")) or DEFAULT_DONE_PROTECT_TAGS
        self._auto_update = bool(config.get("auto_update", False))
        self._update_repo = str(config.get("update_repo") or DEFAULT_REPO_URL).strip() or DEFAULT_REPO_URL
        self._update_cron = str(config.get("update_cron") or "30 4 * * *").strip() or "30 4 * * *"

        stored = self.get_data("last_run")
        self._last_report = stored if isinstance(stored, dict) else {}

        if bool(config.get("onlyonce")):
            self._onlyonce = False
            try:
                self.update_config(self._current_config())
            except Exception as error:  # noqa: BLE001
                logger.warning(f"{self.LOG_TAG}重置「立即运行一次」配置失败：{error}")
            try:
                add_plugin_once_job(
                    self.__class__.__name__,
                    "cleanup_once",
                    self.run_cleanup,
                    "立即运行一次 QB 停滞种子清理",
                    delay_seconds=3,
                    func_kwargs={"manual": True},
                )
            except Exception as error:  # noqa: BLE001
                logger.error(f"{self.LOG_TAG}注册立即运行任务失败：{error}")

    def get_state(self) -> bool:
        """返回插件启用状态。"""
        return bool(self._enabled)

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        """不注册远程命令。"""
        return []

    def get_api(self) -> List[Dict[str, Any]]:
        """不注册额外 API。"""
        return []

    def stop_service(self) -> None:
        """插件没有自建后台线程，停用时仅复位状态。"""
        self._enabled = False

    def get_service(self) -> List[Dict[str, Any]]:
        """注册定时清理服务与（可选）自动更新服务。"""
        if not self._enabled and not self._auto_update:
            return []
        services: List[Dict[str, Any]] = []
        if self._enabled and self._cron:
            try:
                trigger = CronTrigger.from_crontab(self._cron, timezone=settings.TZ)
                services.append({
                    "id": self.__class__.__name__,
                    "name": "QB 种子自动清理",
                    "trigger": trigger,
                    "func": self.run_cleanup,
                    "kwargs": {"manual": False},
                })
            except Exception as error:  # noqa: BLE001
                logger.error(f"{self.LOG_TAG}定时周期无效：{self._cron}（{error}）")
        if self._auto_update and self._update_cron:
            try:
                update_trigger = CronTrigger.from_crontab(self._update_cron, timezone=settings.TZ)
                services.append({
                    "id": f"{self.__class__.__name__}_AutoUpdate",
                    "name": "QB种子自动清理-自动更新",
                    "trigger": update_trigger,
                    "func": self.run_auto_update,
                    "kwargs": {},
                })
            except Exception as error:  # noqa: BLE001
                logger.error(f"{self.LOG_TAG}自动更新周期无效：{self._update_cron}（{error}）")
        return services

    # ------------------------------------------------------------------
    # 自动更新
    # ------------------------------------------------------------------
    def run_auto_update(self, manual: bool = False) -> Dict[str, Any]:
        """检查仓库版本，必要时调用宿主接口更新本插件。"""
        result = check_and_update(
            plugin_id=self.__class__.__name__,
            current_version=self.plugin_version,
            repo_url=self._update_repo,
            mp_domain=settings.MP_DOMAIN() or "",
            api_token=settings.API_TOKEN or "",
            logger=logger,
            tag=self.LOG_TAG,
        )
        if manual and self._notify:
            try:
                self.post_message(
                    mtype=MessageType.Plugin,
                    title="【QB种子自动清理】自动更新",
                    text=(
                        f"本地版本 {result['local']}，仓库版本 {result['remote'] or '-'}；"
                        f"{'已触发更新' if result['updated'] else result['message']}"
                    ),
                )
            except Exception as error:  # noqa: BLE001
                logger.warning(f"{self.LOG_TAG}自动更新通知失败：{error}")
        return result

    # ------------------------------------------------------------------
    # 配置读写辅助
    # ------------------------------------------------------------------
    @staticmethod
    def _as_list(value: Any) -> List[str]:
        if isinstance(value, (list, tuple, set)):
            return [str(item).strip() for item in value if str(item).strip()]
        if isinstance(value, str):
            return [item.strip() for item in value.replace("\n", ",").split(",") if item.strip()]
        return []

    def _current_config(self) -> Dict[str, Any]:
        """返回当前配置（供重置 onlyonce 与表单回填）。"""
        return {
            "enabled": self._enabled,
            "onlyonce": False,
            "notify": self._notify,
            "dry_run": self._dry_run,
            "cron": self._cron,
            "downloaders": list(self._downloaders),
            "stall_hours": self._stall_hours,
            "done_hours": self._done_hours,
            "yizheng_hours": self._yizheng_hours,
            "yizheng_kbps": self._yizheng_kbps,
            "protect_tags": ",".join(self._protect_tags),
            "done_protect_tags": ",".join(self._done_protect_tags),
            "auto_update": self._auto_update,
            "update_repo": self._update_repo,
            "update_cron": self._update_cron,
        }

    @staticmethod
    def _downloader_options() -> List[Dict[str, str]]:
        """列出 MoviePilot 中已配置的 qBittorrent 下载器。"""
        options: List[Dict[str, str]] = []
        try:
            configs = DownloaderHelper().get_configs(include_disabled=True) or {}
        except Exception as error:  # noqa: BLE001
            logger.warning(f"{QBStallCleanup.LOG_TAG}读取下载器配置失败：{error}")
            return options
        for name, conf in configs.items():
            if not name:
                continue
            if str(getattr(conf, "type", "") or "").lower() == "qbittorrent":
                options.append({"title": str(name), "value": str(name)})
        return options

    # ------------------------------------------------------------------
    # 下载器访问与清理
    # ------------------------------------------------------------------
    def _qb_services(self) -> Dict[str, Any]:
        """获取已选且可用的 qBittorrent 下载器实例。"""
        if not self._downloaders:
            logger.warning(f"{self.LOG_TAG}尚未选择下载器")
            return {}
        helper = DownloaderHelper()
        try:
            services = helper.get_services(name_filters=list(self._downloaders)) or {}
        except Exception as error:  # noqa: BLE001
            logger.error(f"{self.LOG_TAG}获取下载器服务失败：{error}")
            return {}
        active: Dict[str, Any] = {}
        for name, info in services.items():
            if not helper.is_downloader(service_type="qbittorrent", service=info):
                logger.warning(f"{self.LOG_TAG}下载器 [{name}] 不是 qBittorrent，已跳过")
                continue
            instance = getattr(info, "instance", None)
            if not instance:
                logger.warning(f"{self.LOG_TAG}下载器 [{name}] 实例不存在，已跳过")
                continue
            try:
                if instance.is_inactive():
                    logger.warning(f"{self.LOG_TAG}下载器 [{name}] 未连接，已跳过")
                    continue
            except Exception as error:  # noqa: BLE001
                logger.warning(f"{self.LOG_TAG}下载器 [{name}] 状态检查失败，已跳过：{error}")
                continue
            active[str(name)] = instance
        if not active:
            logger.warning(f"{self.LOG_TAG}没有可用的 qBittorrent 下载器")
        return active

    def run_cleanup(self, manual: bool = False) -> Optional[Dict[str, Any]]:
        """执行一轮清理（或试运行），返回本次运行摘要。"""
        if not self._enabled and not manual:
            return None
        with self._lock:
            services = self._qb_services()
            if not services:
                message = "未找到可用的 qBittorrent 下载器，本次未执行清理。"
                logger.warning(f"{self.LOG_TAG}{message}")
                if manual and self._notify:
                    self._send_notify("【QB停滞种子清理】未执行", message)
                return None

            now = time.time()
            total_torrents = 0
            deleted_total = 0
            failures: List[str] = []
            items: List[Dict[str, Any]] = []
            per_downloader: List[str] = []

            for name, downloader in services.items():
                try:
                    torrents, error = downloader.get_torrents()
                except Exception as err:  # noqa: BLE001
                    failures.append(f"[{name}] 查询种子列表异常：{err}")
                    logger.error(f"{self.LOG_TAG}[{name}] 查询种子列表异常：{err}")
                    continue
                if error:
                    failures.append(f"[{name}] 查询种子列表失败")
                    logger.error(f"{self.LOG_TAG}[{name}] 查询种子列表失败")
                    continue
                torrents = torrents or []
                total_torrents += len(torrents)
                plan = build_plan(
                    torrents,
                    stall_hours=self._stall_hours,
                    done_hours=self._done_hours,
                    yizheng_hours=self._yizheng_hours,
                    yizheng_kbps=self._yizheng_kbps,
                    protect_tags=self._protect_tags,
                    done_protect_tags=self._done_protect_tags,
                    now=now,
                )
                deleted = 0
                for item in plan:
                    logger.info(f"{self.LOG_TAG}[{name}] 命中 {format_line(item)}")
                    item = dict(item)
                    item["downloader"] = name
                    item["deleted"] = False
                    if not self._dry_run:
                        try:
                            ok = bool(downloader.delete_torrents(delete_file=True, ids=item["hash"]))
                        except Exception as err:  # noqa: BLE001
                            ok = False
                            logger.error(f"{self.LOG_TAG}[{name}] 删除异常 {item['name'][:60]}：{err}")
                        if ok:
                            deleted += 1
                            item["deleted"] = True
                            logger.info(f"{self.LOG_TAG}[{name}] 已删除 {item['name'][:80]}")
                        else:
                            failures.append(f"[{name}] 删除失败：{item['name'][:60]}")
                    items.append(item)
                deleted_total += deleted
                per_downloader.append(f"{name}：种子 {len(torrents)}，命中 {len(plan)}，删除 {deleted}")

            stats = summarize(items)
            report: Dict[str, Any] = {
                "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "manual": bool(manual),
                "dry_run": bool(self._dry_run),
                "total": total_torrents,
                "hits": stats["hits"],
                "total_gb": stats["total_gb"],
                "by_rule": stats["by_rule"],
                "deleted": deleted_total,
                "failures": failures,
                "summary": per_downloader,
                "items": items[:50],
            }
            self._last_report = report
            try:
                self.save_data("last_run", report)
            except Exception as error:  # noqa: BLE001
                logger.warning(f"{self.LOG_TAG}保存最近运行结果失败：{error}")

            mode = "试运行（未删除）" if self._dry_run else f"删除 {deleted_total}/{stats['hits']}"
            headline = (
                f"种子总数 {total_torrents}，命中 {stats['hits']} 条，"
                f"合计 {stats['total_gb']} GB，{mode}"
            )
            logger.info(f"{self.LOG_TAG}完成：{headline}")

            if self._notify and (stats["hits"] > 0 or failures or manual):
                self._send_notify(
                    "【QB停滞种子清理】" + ("试运行结果" if self._dry_run else "清理结果"),
                    self._build_notify_text(headline, items, failures),
                )
            return report

    def _build_notify_text(self, headline: str, items: List[Dict[str, Any]], failures: List[str]) -> str:
        lines = [headline]
        if not items:
            lines.append("本次无命中，种子队列正常。")
        for item in items[:10]:
            lines.append(
                f"[{item.get('rule')}] {str(item.get('name') or '')[:70]} "
                f"({item.get('size_gb')}GB, {item.get('progress')}%, 添加{item.get('age_h')}h)"
            )
        if len(items) > 10:
            lines.append(f"……其余 {len(items) - 10} 条详见插件日志与详情页。")
        if failures:
            lines.append("失败项：" + "；".join(failures[:5]))
        return "\n".join(lines)

    def _send_notify(self, title: str, text: str) -> None:
        try:
            self.post_message(mtype=MessageType.Plugin, title=title, text=text)
        except Exception as error:  # noqa: BLE001
            logger.warning(f"{self.LOG_TAG}发送通知失败：{error}")

    # ------------------------------------------------------------------
    # 配置表单与详情页
    # ------------------------------------------------------------------
    def get_form(self) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        """生成 Vuetify 配置表单。"""
        downloader_items = self._downloader_options()

        def col(md: int, content: List[Dict[str, Any]]) -> Dict[str, Any]:
            return {
                "component": "VCol",
                "props": {"cols": 12, "md": md},
                "content": content,
            }

        form: List[Dict[str, Any]] = [
            {
                "component": "VForm",
                "content": [
                    {
                        "component": "VRow",
                        "content": [
                            col(4, [{"component": "VSwitch", "props": {
                                "model": "enabled", "label": "启用插件", "color": "primary"}}]),
                            col(4, [{"component": "VSwitch", "props": {
                                "model": "onlyonce", "label": "立即运行一次", "color": "primary"}}]),
                            col(4, [{"component": "VSwitch", "props": {
                                "model": "notify", "label": "发送通知", "color": "primary"}}]),
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            col(6, [{"component": "VTextField", "props": {
                                "model": "cron",
                                "label": "执行周期（5 位 cron）",
                                "placeholder": DEFAULT_CRON,
                                "hint": "默认每 2 小时执行一次；例如 0 */2 * * *。",
                                "persistentHint": True,
                            }}]),
                            col(6, [{"component": "VSwitch", "props": {
                                "model": "dry_run",
                                "label": "试运行（只记录命中，不删除任务和文件）",
                                "color": "warning",
                                "hint": "首次建议先试运行核对命中清单，确认无误后关闭。",
                                "persistentHint": True,
                            }}]),
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            col(12, [{"component": "VSelect", "props": {
                                "model": "downloaders",
                                "label": "qBittorrent 下载器",
                                "items": downloader_items,
                                "multiple": True,
                                "chips": True,
                                "clearable": True,
                                "hint": "使用 MoviePilot 中已配置的下载器，无需额外填写地址或令牌。",
                                "persistentHint": True,
                            }}]),
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            col(3, [{"component": "VTextField", "props": {
                                "model": "stall_hours",
                                "label": "停滞门槛（小时）",
                                "type": "number",
                                "hint": "规则 A/C：进度 0% 或 missingFiles 超过该时长。",
                                "persistentHint": True,
                            }}]),
                            col(3, [{"component": "VTextField", "props": {
                                "model": "done_hours",
                                "label": "未完成超时（小时）",
                                "type": "number",
                                "hint": "规则 B：未满 100% 且添加超过该时长。",
                                "persistentHint": True,
                            }}]),
                            col(3, [{"component": "VTextField", "props": {
                                "model": "yizheng_hours",
                                "label": "已整做种门槛（小时）",
                                "type": "number",
                                "hint": "规则 D：带「已整」、100% 且做种达到该时长。",
                                "persistentHint": True,
                            }}]),
                            col(3, [{"component": "VTextField", "props": {
                                "model": "yizheng_kbps",
                                "label": "已整上传阈值（KB/s）",
                                "type": "number",
                                "hint": "规则 D：上传速度低于该值才清理（含 0）。",
                                "persistentHint": True,
                            }}]),
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            col(6, [{"component": "VTextField", "props": {
                                "model": "protect_tags",
                                "label": "保护标签（逗号分隔）",
                                "hint": "带这些标签的任务一律不删，默认：HR,H&R,保种,做种。",
                                "persistentHint": True,
                            }}]),
                            col(6, [{"component": "VTextField", "props": {
                                "model": "done_protect_tags",
                                "label": "已整标签（逗号分隔）",
                                "hint": "100% 做种任务只有带该标签才会按规则 D 判断；未完成时受保护。",
                                "persistentHint": True,
                            }}]),
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            col(4, [{"component": "VSwitch", "props": {
                                "model": "auto_update",
                                "label": "自动更新插件",
                                "color": "primary",
                                "hint": "开启后按检查周期比对仓库版本，发现新版本时自动重装本插件。",
                                "persistentHint": True,
                            }}]),
                            col(4, [{"component": "VTextField", "props": {
                                "model": "update_cron",
                                "label": "更新检查周期（5 位 cron）",
                                "placeholder": "30 4 * * *",
                                "hint": "默认每天 04:30 检查一次。",
                                "persistentHint": True,
                            }}]),
                            col(4, [{"component": "VTextField", "props": {
                                "model": "update_repo",
                                "label": "插件仓库地址",
                                "hint": "自动更新使用的 GitHub 仓库地址。",
                                "persistentHint": True,
                            }}]),
                        ],
                    },
                ],
            }
        ]
        model = self._current_config()
        return form, model

    def get_page(self) -> List[Dict[str, Any]]:
        """展示最近一次运行的命中明细。"""
        report = self._last_report or {}
        if not report:
            return [{
                "component": "VAlert",
                "props": {
                    "type": "info",
                    "variant": "tonal",
                    "title": "QB 停滞种子清理",
                    "text": "尚未运行。配置下载器后保存并开启「立即运行一次」可手动触发首轮。",
                },
            }]

        mode = "试运行" if report.get("dry_run") else f"删除 {report.get('deleted', 0)}/{report.get('hits', 0)}"
        summary = (
            f"运行时间：{report.get('time', '-')}｜种子总数 {report.get('total', 0)}｜"
            f"命中 {report.get('hits', 0)} 条｜合计 {report.get('total_gb', 0)} GB｜{mode}"
        )
        if report.get("failures"):
            summary += f"｜失败 {len(report.get('failures') or [])} 项"

        content: List[Dict[str, Any]] = [
            {"component": "VAlert", "props": {
                "type": "warning" if report.get("dry_run") else "success",
                "variant": "tonal",
                "title": "最近一次运行",
                "text": summary,
            }},
        ]
        items = report.get("items") or []
        if items:
            rows = []
            for item in items:
                rows.append({
                    "component": "VListItem",
                    "props": {"class": "px-2"},
                    "content": [
                        {"component": "VListItemTitle", "text": f"[{item.get('rule')}] {item.get('name')}"},
                        {"component": "VListItemSubtitle", "text": (
                            f"{item.get('downloader', '')}｜{item.get('size_gb')} GB｜"
                            f"{item.get('progress')}% {item.get('state')}｜添加 {item.get('age_h')}h｜"
                            f"做种 {item.get('seeding_h')}h｜上传 {item.get('upspeed_kb')} KB/s｜"
                            f"{'已删除' if item.get('deleted') else '未删除'}"
                        )},
                    ],
                })
            content.append({
                "component": "VCard",
                "props": {"class": "mt-2"},
                "content": [
                    {"component": "VCardTitle", "props": {"class": "text-subtitle-1"}, "text": "命中明细（最多 50 条）"},
                    {"component": "VList", "props": {"density": "compact"}, "content": rows},
                ],
            })
        else:
            content.append({
                "component": "VAlert",
                "props": {"type": "info", "variant": "tonal", "text": "本次无命中，种子队列正常。"},
            })
        if report.get("failures"):
            content.append({
                "component": "VAlert",
                "props": {
                    "type": "error",
                    "variant": "tonal",
                    "title": "失败项",
                    "text": "；".join(str(x) for x in (report.get("failures") or [])[:10]),
                },
            })
        return content
