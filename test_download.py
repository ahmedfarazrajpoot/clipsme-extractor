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

    def test_region_error_returns_to_client_without_waiting_for_more_attempts(self):
        self.run_cmd.return_value = subprocess.CompletedProcess([], 1, stderr=
            "The uploader has not made this video available in your country.\nNo formats.")
        self.assertEqual(server.fetch(self.url, "1080"), (None, "Video unavailable in this region"))
        self.assertEqual(self.run_cmd.call_count, 1)
        server._try_mirror_download.assert_not_called()
        self.assertFalse(server._region_unavailable("This video is private"))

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

    def test_1a_security_and_negative_paths(self):
        import io
        import json
        with tempfile.TemporaryDirectory() as td:
            with patch.object(server, "CACHE_DIR", td), \
                 patch.object(server, "RUNTIME_COOKIES_FILE", str(Path(td) / "yt_cookies.txt")), \
                 patch.object(server, "RUNTIME_PROXY_FILE", str(Path(td) / "yt_proxy.txt")), \
                 patch.object(server, "RUNTIME_AI_KEYS_FILE", str(Path(td) / "ai_keys.json")):
                # Health masks secret mount path
                sec_file = Path(td) / "secret_cookies.txt"
                sec_file.write_text("# Netscape HTTP Cookie File\n.youtube.com\tTRUE\t/\tTRUE\t0\tSID\tabc\n")
                with patch.dict(server.os.environ, {"YTDLP_COOKIES_FILE": str(sec_file)}):
                    _, src = server.active_cookies_info()
                    self.assertEqual(src, "env-secret")

                # Admin route rejects disallowed Origin and missing CLIPSME_OWNER_TOKEN
                ok, err = server._authorize_admin({"Origin": "https://evil.example"})
                self.assertFalse(ok)
                self.assertIn("forbidden origin", err)
                with patch.dict(server.os.environ, {"CLIPSME_OWNER_TOKEN": "topsecret-token"}):
                    ok2, _ = server._authorize_admin({"Origin": "https://ahmedfarazrajpoot.github.io"})
                    self.assertFalse(ok2)
                    ok3, _ = server._authorize_admin({
                        "Origin": "https://ahmedfarazrajpoot.github.io",
                        "X-ClipsMe-Owner-Token": "topsecret-token",
                    })
                    self.assertTrue(ok3)

                # Safe numeric parsing & redirect hardening
                self.assertIsNone(server._safe_content_length({"Content-Length": "abc"}, 1000))
                self.assertIsNone(server._safe_content_length({"Content-Length": "9999"}, 1000))
                self.assertEqual(server._safe_float("nan", 60.0, 60.0, 600.0), 60.0)
                self.assertEqual(server._safe_int("bad", 10, 1, 24), 10)
                redir = server._file_redirect("a.mp4", "0")
                self.assertTrue(redir.startswith("/file/a.mp4"))

                # End-to-end Handler /download host rejection returns 400
                sent = io.BytesIO()
                h = object.__new__(server.Handler)
                h.path = "/download?url=https://example.com/video"
                h.command = "GET"
                h.client_address = ("192.0.2.5", 1000)
                h.headers = {"Host": "127.0.0.1:8080"}
                h.request_version = "HTTP/1.1"
                h.wfile = sent
                h._headers_buffer = []
                h.send_response = lambda code, msg=None: h._headers_buffer.append(code)
                h.send_header = lambda k, v: None
                h.end_headers = lambda: None
                h.do_GET()
                self.assertEqual(h._headers_buffer[0], 400)
                self.assertEqual(json.loads(sent.getvalue().decode())["error"], "host not allowed")

    def test_1b_prune_cache_keeps_newest_within_limit(self):
        import os
        with tempfile.TemporaryDirectory() as td:
            f1 = Path(td) / "old.mp4"
            f2 = Path(td) / "new.mp4"
            f1.write_bytes(b"a" * (600 * 1024))
            f2.write_bytes(b"b" * (600 * 1024))
            os.utime(f1, (1000, 1000))
            os.utime(f2, (2000, 2000))
            with patch.object(server, "CACHE_DIR", td), patch.object(server, "CACHE_MAX_MB", 1):
                server.prune_cache()
            self.assertFalse(f1.exists())
            self.assertTrue(f2.exists())

    def test_1c_caption_and_next_heatmap_fallbacks(self):
        import json
        json3 = json.dumps({"events": [{"tStartMs": 1500, "dDurationMs": 2500, "segs": [{"utf8": "Hello"}, {"utf8": " world"}]}]})
        self.assertEqual(server._parse_caption_payload(json3), [{"t": 1.5, "end": 4.0, "text": "Hello world"}])
        xml = "<transcript><text start=\"2.0\" dur=\"3.5\">Line   one</text></transcript>"
        self.assertEqual(server._parse_caption_payload(xml), [{"t": 2.0, "end": 5.5, "text": "Line one"}])
        next_payload = '{"approxDurationMs":"120000","startMillis":"0","durationMillis":"12000","intensityScoreNormalized":0.85}'
        class FakeResp:
            def __init__(self, body):
                self._b = body.encode()
            def read(self, *_):
                return self._b
        fake_opener = type("O", (), {"open": lambda self, *a, **kw: FakeResp(next_payload)})()
        with patch.object(server.subprocess, "run", side_effect=subprocess.SubprocessError("blocked")), \
             patch.object(server, "_YT_META_CACHE", {}), \
             patch.object(server, "_fetch_yt_info_and_captions", return_value=(None, [])), \
             patch.object(server, "_it_opener", return_value=fake_opener), \
             patch.object(server, "_yt_data_api_info", return_value={"duration": 120, "title": "T"}):
            res = server._replay_info("abcdefghijk")
        self.assertEqual(res["duration"], 120)
        self.assertEqual(len(res["heatmap"]), 1)
        self.assertEqual(res["heatmap"][0]["value"], 0.85)


if __name__ == "__main__":
    unittest.main()
