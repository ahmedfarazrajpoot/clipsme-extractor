"""Offline regression tests for the download route. No real credentials."""
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import server


class DownloadTest(unittest.TestCase):
    url = "https://www.youtube.com/watch?v=abcdefghijk"

    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.jar = Path(work.name) / "secret.txt"
        self.jar.write_text("test cookie jar")
        self.enterContext(patch.object(server, "CACHE_DIR", work.name))
        for name, result in [
            ("active_cookies_file", str(self.jar)),
            ("active_proxy_url", ""),
            ("_try_innertube_2amb", (False, "")),
            ("_try_mirror_download", False),
            ("ensure_pot_server", False),
            ("pot_server_alive", False),
            ("ensure_warp_proxy", True),
        ]:
            self.enterContext(patch.object(server, name, return_value=result))
        self.run_cmd = self.enterContext(patch.object(server.subprocess, "run"))

    def test_uses_private_cookie_copy_before_anonymous_fallback(self):
        def succeed(cmd, **kwargs):
            jar = Path(cmd[cmd.index("--cookies") + 1])
            self.assertNotEqual(jar, self.jar)
            self.assertEqual(jar.read_text(), self.jar.read_text())
            self.assertIn("availability=public", cmd)
            self.assertIn("availability=unlisted", cmd)
            jar.write_text("updated by yt-dlp")
            self.assertNotIn("--proxy", cmd)
            out = cmd[cmd.index("-o") + 1] % {"ext": "mp4"}
            Path(out).write_bytes(bytes(100_001))
            return subprocess.CompletedProcess(cmd, 0)

        self.run_cmd.side_effect = succeed
        path, err = server.fetch(self.url, "720")
        self.assertIsNone(err)
        self.assertTrue(Path(path).exists())
        server.ensure_warp_proxy.assert_not_called()
        self.assertFalse(server._try_innertube_2amb.call_args.kwargs.get("cookies_path"))
        self.assertEqual(self.jar.read_text(), "test cookie jar")
        cmd = self.run_cmd.call_args.args[0]
        self.assertFalse(Path(cmd[cmd.index("--cookies") + 1]).exists())

    def test_bot_check_survives_unrelated_fallback_errors(self):
        self.run_cmd.side_effect = [
            subprocess.CompletedProcess([], 1, stderr="Sign in to confirm you're not a bot"),
            subprocess.CompletedProcess([], 1, stderr="format unavailable"),
        ]
        self.assertEqual(server.fetch(self.url, "720"), (None, "YouTube bot-check"))
        self.assertEqual(server.LAST_DOWNLOAD_STATUS, "Bot-check")
        self.assertNotIn("--cookies", self.run_cmd.call_args.args[0])

    def test_other_platform_does_not_get_youtube_cookies(self):
        self.run_cmd.return_value = subprocess.CompletedProcess([], 1, stderr="unavailable")
        self.assertEqual(server.fetch("https://vimeo.com/12345", "720"), (None, "unavailable"))
        self.assertNotIn("--cookies", self.run_cmd.call_args.args[0])

    def test_full_hd_output_for_lower_resolution_source(self):
        self.assertIn("scale=1080:1920", server._clip_filter(1280, 720, "9:16"))
        self.assertIn("scale=1920:1080", server._clip_filter(1280, 720, "16:9"))
        self.assertIn("scale=1080:1080", server._clip_filter(1280, 720, "1:1"))

    def test_analyzer_rejects_short_windows_and_prioritizes_stronger_content(self):
        transcript = [
            {"t": 4, "end": 10, "text": "Introduction"},
            {"t": 75, "end": 80, "text": "Wait! What? The shocking truth!"},
        ]
        with patch.object(server, "_fetch_yt_info_and_captions", return_value=({"duration": 120}, transcript)), \
             patch.object(server, "_llm_pick_highlights", return_value=[{"start": 1, "end": 21}]):
            result, err = server.method1_analyze(self.url, min_len=15, max_len=45, count=2)
        self.assertIsNone(err)
        self.assertEqual(len(result["clips"]), 2)
        self.assertEqual(result["clips"][0]["start"], 60)
        for c in result["clips"]:
            self.assertGreaterEqual(c["end"] - c["start"], 60)


if __name__ == "__main__":
    unittest.main()
