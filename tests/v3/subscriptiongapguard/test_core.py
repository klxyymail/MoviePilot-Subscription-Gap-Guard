from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "plugins.v3" / "subscriptiongapguard"))

from core import (  # noqa: E402
    build_repair_payload,
    compute_gap,
    expected_episodes,
    format_episodes,
    normalize_title,
    parse_episode_numbers,
    season_episodes,
)


def test_parse_episode_numbers_from_json_text():
    assert parse_episode_numbers("[1, 2, 3]") == {1, 2, 3}
    assert parse_episode_numbers("1,2,3") == {1, 2, 3}
    assert parse_episode_numbers({"201": 100, "202": 100}) == {201, 202}


def test_expected_episodes_treats_zero_start_as_one():
    assert expected_episodes(0, 260) == set(range(1, 261))
    assert expected_episodes(201, 203) == {201, 202, 203}


def test_compute_gap_detects_false_present():
    note = {201, 202, 203}
    actual = {201, 203}
    expected = {201, 202, 203}
    gap = compute_gap(note, actual, expected, host_lack=1)
    assert gap is not None
    assert gap["false_present"] == [202]
    assert gap["actual_missing_count"] == 1
    assert gap["host_lack_mismatch"] is False


def test_build_repair_payload_keeps_actual_episodes():
    note = {201, 202, 203}
    actual = {201, 203}
    expected = {201, 202, 203}
    gap = compute_gap(note, actual, expected, host_lack=0)
    payload = build_repair_payload(note, actual, expected, gap)
    assert payload["note"] == [201, 203]
    assert payload["lack_episode"] == 1


def test_normalize_title_and_season_episodes():
    assert normalize_title("吞噬星空 (2020)") == normalize_title("吞噬星空2020")

    class Season:
        def __init__(self, season, episodes):
            self.season = season
            self.episodes = episodes

    result = season_episodes([Season(1, [1, 2, 3]), Season(2, [1, 3])])
    assert result == {1: {1, 2, 3}, 2: {1, 3}}


def test_format_episodes_compresses_ranges():
    assert format_episodes([1, 2, 3, 5]) == "1-3, 5"
