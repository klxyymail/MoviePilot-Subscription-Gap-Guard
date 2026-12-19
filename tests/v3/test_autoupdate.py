"""自动更新核心单元测试（仅依赖标准库）。"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "plugins.v3" / "qbstallcleanup"))

from autoupdate import is_newer, parse_version, _repo_to_raw  # noqa: E402


class AutoUpdateTest(unittest.TestCase):
    def test_parse_version(self):
        self.assertEqual(parse_version("1.2.3"), (1, 2, 3))
        self.assertEqual(parse_version("v2.0"), (2, 0, 0))
        self.assertEqual(parse_version("bad"), (0, 0, 0))

    def test_is_newer(self):
        self.assertTrue(is_newer("1.1.0", "1.0.2"))
        self.assertFalse(is_newer("1.0.2", "1.1.0"))
        self.assertFalse(is_newer("1.0.0", "1.0.0"))

    def test_repo_to_raw(self):
        self.assertEqual(
            _repo_to_raw("https://github.com/klxyymail/MoviePilot-plugin"),
            "https://raw.githubusercontent.com/klxyymail/MoviePilot-plugin/main/package.v3.json",
        )


if __name__ == "__main__":
    unittest.main()
