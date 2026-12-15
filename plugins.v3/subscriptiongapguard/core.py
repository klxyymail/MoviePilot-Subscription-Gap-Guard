"""Pure helpers for SubscriptionGapGuard.

This module intentionally has no MoviePilot imports so unit tests can run without
the MoviePilot runtime.
"""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any, Dict, Iterable, List, Optional, Set

_NUMBER_RE = re.compile(r"\d+")
_NON_WORD_RE = re.compile(r"[\W_]+", re.UNICODE)


def to_int(value: Any) -> Optional[int]:
    """Return a strict positive-or-zero integer when the value is unambiguous."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    if isinstance(value, str):
        text = value.strip()
        if text.isdigit():
            return int(text)
    return None


def parse_episode_numbers(value: Any) -> Set[int]:
    """Parse episode numbers from lists, dict keys, JSON text, or loose text."""
    result: Set[int] = set()
    if value is None:
        return result

    if isinstance(value, dict):
        for key in value.keys():
            number = to_int(key)
            if number is not None and number > 0:
                result.add(number)
        return result

    if isinstance(value, (list, tuple, set)):
        for item in value:
            result.update(parse_episode_numbers(item))
        return result

    if isinstance(value, str):
        text = value.strip()
        if not text:
            return result
        try:
            decoded = json.loads(text)
        except (TypeError, ValueError, json.JSONDecodeError):
            decoded = None
        if decoded is not None and decoded != text:
            return parse_episode_numbers(decoded)
        for match in _NUMBER_RE.findall(text):
            number = int(match)
            if number > 0:
                result.add(number)

    number = to_int(value)
    if number is not None and number > 0:
        result.add(number)
    return result


def expected_episodes(start_episode: Any, total_episode: Any, max_episodes: int = 5000) -> Set[int]:
    """Build the target episode range from subscription fields."""
    start = to_int(start_episode) or 1
    total = to_int(total_episode) or 0
    if start <= 0:
        start = 1
    if total <= 0 or max_episodes <= 0:
        return set()
    end = min(total, start + max_episodes - 1)
    if end < start:
        return set()
    return set(range(start, end + 1))


def normalize_title(value: Any) -> str:
    """Normalize titles for conservative title-plus-year matching."""
    return _NON_WORD_RE.sub("", str(value or "").casefold())


def normalize_year(value: Any) -> Optional[str]:
    """Return a four-digit year string when available."""
    number = to_int(value)
    if number is None:
        match = _NUMBER_RE.search(str(value or ""))
        return match.group(0) if match and len(match.group(0)) == 4 else None
    text = str(number)
    return text if len(text) == 4 else None


def season_episodes(season_infos: Iterable[Any]) -> Dict[int, Set[int]]:
    """Convert MediaServerSeasonInfo-like objects into a season -> episodes map."""
    result: Dict[int, Set[int]] = {}
    for info in season_infos or []:
        if info is None:
            continue
        if isinstance(info, dict):
            season = to_int(info.get("season") or info.get("SeasonIndex") or info.get("SeasonNumber"))
            raw_episodes = info.get("episodes") or info.get("Episodes") or []
        else:
            season = to_int(getattr(info, "season", None))
            raw_episodes = getattr(info, "episodes", None) or []
        if season is None:
            continue
        bucket = result.setdefault(season, set())
        for raw in raw_episodes if isinstance(raw_episodes, (list, tuple, set)) else [raw_episodes]:
            if isinstance(raw, dict):
                number = to_int(raw.get("IndexNumber") or raw.get("episode") or raw.get("EpisodeNumber"))
            else:
                number = to_int(getattr(raw, "index", None)) or to_int(raw)
            if number is not None and number > 0:
                bucket.add(number)
    return result


def compute_gap(
    note: Set[int],
    actual: Set[int],
    expected: Set[int],
    host_lack: Any,
    min_false_present: int = 1,
) -> Optional[Dict[str, Any]]:
    """Return a high-confidence mismatch description, or None when no repair is warranted."""
    false_present = sorted((note & expected) - actual)
    actual_missing = sorted(expected - actual)
    if len(false_present) < max(1, min_false_present):
        return None
    if not actual_missing:
        return None
    host_lack_int = to_int(host_lack)
    return {
        "false_present": false_present,
        "actual_missing": actual_missing,
        "false_present_count": len(false_present),
        "actual_missing_count": len(actual_missing),
        "host_lack": host_lack_int,
        "host_lack_mismatch": host_lack_int is None or host_lack_int != len(actual_missing),
    }


def build_repair_payload(note: Set[int], actual: Set[int], expected: Set[int], gap: Dict[str, Any]) -> Dict[str, Any]:
    """Build the conservative subscription update used by automatic repair."""
    false_present = set(gap.get("false_present") or [])
    repaired_note = sorted((note - false_present) | (actual & expected))
    new_lack = len(expected - set(repaired_note))
    return {
        "note": repaired_note,
        "lack_episode": new_lack,
    }


def fingerprint(*parts: Any) -> str:
    """Return a stable short fingerprint for consecutive-detection tracking."""
    normalized = []
    for part in parts:
        if isinstance(part, (set, frozenset)):
            normalized.append(",".join(str(item) for item in sorted(part)))
        elif isinstance(part, (list, tuple)):
            normalized.append(",".join(str(item) for item in part))
        else:
            normalized.append(str(part))
    payload = "|".join(normalized).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()[:16]


def format_episodes(numbers: Iterable[int], limit: int = 40) -> str:
    """Format episode numbers as compressed ranges with a display cap."""
    values = sorted(set(int(item) for item in numbers if int(item) > 0))
    if not values:
        return "无"
    ranges: List[str] = []
    start = previous = values[0]
    shown = 0
    for number in values[1:]:
        if number == previous + 1:
            previous = number
            continue
        text = str(start) if start == previous else f"{start}-{previous}"
        ranges.append(text)
        shown += 1
        if shown >= limit:
            break
        start = previous = number
    if shown < limit:
        text = str(start) if start == previous else f"{start}-{previous}"
        ranges.append(text)
    result = ", ".join(ranges)
    if len(values) > limit:
        result += f" …（共 {len(values)} 集）"
    return result
