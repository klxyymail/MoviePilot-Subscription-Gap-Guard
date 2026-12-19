"""qBittorrent 停滞种子清理规则核心。

本模块只包含纯函数，不依赖 MoviePilot、qBittorrent 客户端或网络，便于单元测试。
规则与独立脚本 ``qb_stall_cleanup.py`` 保持一致：

* A 未开始下载：进度 0%、添加超过 ``stall_hours`` 小时，状态为停滞/排队类状态，
  或当前下载速度为 0 -> 删除任务并删除文件。
* B 久未完成：进度 < 100%、添加超过 ``done_hours`` 小时 -> 删除任务并删除文件。
* C 文件丢失：状态为 ``missingFiles`` 且添加超过 ``stall_hours`` 小时 -> 删除任务并删除文件。
* D 已整理做种清理：进度 100%、标签含「已整」、做种时间达到 ``yizheng_hours`` 小时，
  且上传速度低于 ``yizheng_kbps`` KB/s（含 0）-> 删除任务并删除文件。

保护规则：
* 标签含 ``protect_tags``（默认 HR / H&R / 保种 / 做种）的任务一律不删除。
* 进度 100% 且不带「已整」等 ``done_protect_tags`` 标签的做种任务一律不删除。
* 进度 < 100% 且带「已整」标签的任务仍受保护，不会被 A/B/C 规则清理。
"""

from __future__ import annotations

import time
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

DEFAULT_STALL_HOURS = 2.0
DEFAULT_DONE_HOURS = 24.0
DEFAULT_YIZHENG_HOURS = 48.0
DEFAULT_YIZHENG_KBPS = 100.0
DEFAULT_PROTECT_TAGS = ("HR", "H&R", "保种", "做种")
DEFAULT_DONE_PROTECT_TAGS = ("已整",)
DEFAULT_CRON = "0 */2 * * *"

# qBittorrent 未开始下载时可能出现的停滞/排队类状态（与脚本一致）。
STALL_STATES = frozenset({"stalledDL", "metaDL", "queuedDL", "pausedDL", "stoppedDL"})


def parse_tags(value: Any) -> Tuple[str, ...]:
    """把逗号/换行分隔的标签文本或列表规范化为去重后的标签元组。"""
    if not value:
        return ()
    if isinstance(value, (list, tuple, set)):
        raw = [str(item).strip() for item in value]
    else:
        raw = str(value).replace("，", ",").replace("\n", ",").split(",")
    seen: List[str] = []
    for item in raw:
        tag = str(item).strip()
        if tag and tag not in seen:
            seen.append(tag)
    return tuple(seen)


def to_float(value: Any, default: float) -> float:
    """宽松解析浮点数，解析失败时返回默认值。"""
    try:
        text = str(value).strip()
        if not text:
            return default
        return float(text)
    except (TypeError, ValueError):
        return default


def to_int(value: Any, default: int) -> int:
    """宽松解析整数，解析失败时返回默认值。"""
    try:
        text = str(value).strip()
        if not text:
            return default
        return int(float(text))
    except (TypeError, ValueError):
        return default


def _size_bytes(torrent: Dict[str, Any]) -> int:
    """读取种子体积（字节），兼容 qB 的 size 与 total_size 字段。"""
    for key in ("size", "total_size"):
        try:
            value = int(torrent.get(key) or 0)
        except (TypeError, ValueError):
            value = 0
        if value > 0:
            return value
    return 0


def build_plan(
    torrents: Iterable[Dict[str, Any]],
    *,
    stall_hours: float = DEFAULT_STALL_HOURS,
    done_hours: float = DEFAULT_DONE_HOURS,
    yizheng_hours: float = DEFAULT_YIZHENG_HOURS,
    yizheng_kbps: float = DEFAULT_YIZHENG_KBPS,
    protect_tags: Sequence[str] = DEFAULT_PROTECT_TAGS,
    done_protect_tags: Sequence[str] = DEFAULT_DONE_PROTECT_TAGS,
    now: Optional[float] = None,
) -> List[Dict[str, Any]]:
    """计算命中清理规则的种子清单。

    :param torrents: 下载器返回的种子信息序列（dict 或 dict-like）
    :param stall_hours: 规则 A/C 的添加时长门槛（小时）
    :param done_hours: 规则 B 的添加时长门槛（小时）
    :param yizheng_hours: 规则 D 的做种时长门槛（小时）
    :param yizheng_kbps: 规则 D 的上传速度上限（KB/s，低于该值才命中）
    :param protect_tags: 任意进度都受保护的标签
    :param done_protect_tags: 100% 做种时需先带该标签才允许按规则 D 清理的标签
    :param now: 用于计算时长的当前时间戳，默认取系统当前时间
    :return: 命中清单，每项包含 rule/hash/name 与展示字段
    """
    current = time.time() if now is None else float(now)
    protect = tuple(tag.lower() for tag in protect_tags if str(tag).strip())
    done_protect = tuple(tag.lower() for tag in done_protect_tags if str(tag).strip())
    plan: List[Dict[str, Any]] = []

    for torrent in torrents:
        tags_text = str(torrent.get("tags") or "").lower()
        protected = any(tag in tags_text for tag in protect)

        try:
            added_on = float(torrent.get("added_on") or current)
        except (TypeError, ValueError):
            added_on = current
        age_hours = max(0.0, (current - added_on) / 3600.0)

        try:
            progress = float(torrent.get("progress") or 0)
        except (TypeError, ValueError):
            progress = 0.0
        state = str(torrent.get("state") or "")

        try:
            seeding_hours = float(torrent.get("seeding_time") or 0) / 3600.0
        except (TypeError, ValueError):
            seeding_hours = 0.0
        try:
            upspeed = float(torrent.get("upspeed") or 0)
        except (TypeError, ValueError):
            upspeed = 0.0
        try:
            dlspeed = float(torrent.get("dlspeed") or 0)
        except (TypeError, ValueError):
            dlspeed = 0.0

        rule: Optional[str] = None
        if progress >= 0.999:
            # 100% 做种任务：受保护标签优先；其余仅在带「已整」、做种够久且上传够慢时清理。
            if protected:
                continue
            if any(tag in tags_text for tag in done_protect) \
                    and seeding_hours >= yizheng_hours \
                    and upspeed < yizheng_kbps * 1024:
                rule = "D"
            else:
                continue
        else:
            if protected or any(tag in tags_text for tag in done_protect):
                continue
            if state == "missingFiles" and age_hours >= stall_hours:
                rule = "C"
            elif progress <= 0.0005 and age_hours >= stall_hours \
                    and (state in STALL_STATES or dlspeed == 0):
                rule = "A"
            elif age_hours >= done_hours:
                rule = "B"

        if not rule:
            continue

        size = _size_bytes(torrent)
        plan.append({
            "rule": rule,
            "hash": str(torrent.get("hash") or ""),
            "name": str(torrent.get("name") or ""),
            "state": state,
            "age_h": round(age_hours, 1),
            "seeding_h": round(seeding_hours, 1),
            "upspeed_kb": round(upspeed / 1024.0, 1),
            "progress": round(progress * 100.0, 2),
            "size": size,
            "size_gb": round(size / 1024.0 ** 3, 2),
            "tags": str(torrent.get("tags") or ""),
        })

    plan.sort(key=lambda item: (item["rule"], -item["age_h"]))
    return plan


def summarize(plan: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    """汇总命中清单的条数与总大小（GB）。"""
    total_bytes = sum(int(item.get("size") or 0) for item in plan)
    by_rule: Dict[str, int] = {}
    for item in plan:
        rule = str(item.get("rule") or "")
        by_rule[rule] = by_rule.get(rule, 0) + 1
    return {
        "hits": len(plan),
        "total_bytes": total_bytes,
        "total_gb": round(total_bytes / 1024.0 ** 3, 2),
        "by_rule": by_rule,
    }


def format_line(item: Dict[str, Any]) -> str:
    """把单条命中项格式化为一行日志文本。"""
    return (
        f"[{item.get('rule')}] {item.get('name')} | "
        f"{item.get('size_gb')}GB {item.get('progress')}% {item.get('state')} "
        f"添加{item.get('age_h')}h 做种{item.get('seeding_h')}h 上传{item.get('upspeed_kb')}KB/s"
    )
