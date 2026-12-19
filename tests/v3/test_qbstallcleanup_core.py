"""QB 停滞种子清理规则核心单元测试（仅依赖标准库）。"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "plugins.v3" / "qbstallcleanup"))

from core import build_plan, parse_tags, summarize  # noqa: E402

NOW = 1_800_000_000


def torrent(**kwargs):
    base = {
        "hash": "h" * 40,
        "name": "demo",
        "state": "stalledDL",
        "progress": 0.0,
        "added_on": NOW - 3 * 3600,
        "seeding_time": 0,
        "upspeed": 0,
        "dlspeed": 0,
        "size": 1024 ** 3,
        "tags": "",
    }
    base.update(kwargs)
    return base


class BuildPlanTest(unittest.TestCase):
    def test_rule_a_zero_progress_stalled(self):
        self.assertEqual([p["rule"] for p in build_plan([torrent()], now=NOW)], ["A"])

    def test_rule_a_requires_age_and_zero_speed(self):
        young = torrent(added_on=NOW - 3600)
        moving = torrent(state="downloading", dlspeed=2048)
        self.assertEqual(build_plan([young, moving], now=NOW), [])

    def test_rule_a_queued_state(self):
        self.assertEqual([p["rule"] for p in build_plan([torrent(state="queuedDL")], now=NOW)], ["A"])

    def test_rule_b_unfinished_over_24h(self):
        item = torrent(state="stalledDL", progress=0.5, dlspeed=100, added_on=NOW - 25 * 3600)
        self.assertEqual([p["rule"] for p in build_plan([item], now=NOW)], ["B"])

    def test_rule_c_missing_files(self):
        item = torrent(state="missingFiles", progress=0.0, dlspeed=100)
        self.assertEqual([p["rule"] for p in build_plan([item], now=NOW)], ["C"])

    def test_rule_d_yizheng_seeding(self):
        item = torrent(state="stalledUP", progress=1.0, seeding_time=49 * 3600,
                       upspeed=0, tags="MOVIEPILOT, 已整")
        self.assertEqual([p["rule"] for p in build_plan([item], now=NOW)], ["D"])

    def test_rule_d_skips_fast_upload_or_young_seeding(self):
        fast = torrent(state="stalledUP", progress=1.0, seeding_time=50 * 3600,
                       upspeed=200 * 1024, tags="已整")
        young = torrent(state="stalledUP", progress=1.0, seeding_time=10 * 3600,
                        upspeed=0, tags="已整")
        self.assertEqual(build_plan([fast, young], now=NOW), [])

    def test_protect_tags_always_kept(self):
        items = [
            torrent(tags="H&R"),
            torrent(tags="HR, 保种"),
            torrent(tags="做种"),
            torrent(state="stalledUP", progress=1.0, seeding_time=99 * 3600,
                    upspeed=0, tags="已整, HR"),
        ]
        self.assertEqual(build_plan(items, now=NOW), [])

    def test_completed_without_yizheng_kept(self):
        item = torrent(state="stalledUP", progress=1.0, seeding_time=99 * 3600,
                       upspeed=0, tags="MOVIEPILOT")
        self.assertEqual(build_plan([item], now=NOW), [])

    def test_unfinished_yizheng_still_protected(self):
        item = torrent(state="downloading", progress=0.5, dlspeed=10,
                       added_on=NOW - 30 * 3600, tags="已整")
        self.assertEqual(build_plan([item], now=NOW), [])

    def test_custom_thresholds_and_tags(self):
        item = torrent(added_on=NOW - 1.5 * 3600)
        self.assertEqual(len(build_plan([item], now=NOW, stall_hours=1.0)), 1)
        self.assertEqual(build_plan([torrent(tags="自定义")], now=NOW, protect_tags=("自定义",)), [])

    def test_summary_counts_and_size(self):
        plan = build_plan([
            torrent(size=2 * 1024 ** 3),
            torrent(state="stalledUP", progress=1.0, seeding_time=49 * 3600, upspeed=0,
                    tags="已整", size=1024 ** 3),
        ], now=NOW)
        stats = summarize(plan)
        self.assertEqual(stats["hits"], 2)
        self.assertEqual(stats["total_gb"], 3.0)
        self.assertEqual(stats["by_rule"], {"A": 1, "D": 1})

    def test_parse_tags(self):
        self.assertEqual(parse_tags("HR，H&R, 保种\n做种"), ("HR", "H&R", "保种", "做种"))
        self.assertEqual(parse_tags(["a", " b ", "a"]), ("a", "b"))
        self.assertEqual(parse_tags(None), ())


if __name__ == "__main__":
    unittest.main()
