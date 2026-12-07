#!/usr/bin/env python3
"""ClipsMe extractor server — own yt-dlp route (VPS, no third-party service).

How it works: yt-dlp downloads the video+audio for a page URL, ffmpeg merges
them into one real MP4 (H.264+AAC when available), and this server serves
that file. The ClipsMe Cloudflare Worker uses it as UPSTREAM:
  Worker -> GET <this server>/download?url=<page>&quality=720 -> 302 to
  <this server>/file/<id>.mp4 -> the file itself.

Endpoints:
  GET /health                          -> {"ok": true}
  GET /download?url=<page>&quality=720 -> 302 to /file/<id>.mp4 (or 502 JSON)
  GET /file/<id>.mp4                   -> the merged MP4 (video/mp4)

Env:
  PORT (default 8080), CACHE_DIR (default ./cache), CACHE_MAX_MB (default 2048)
  YTDLP_COOKIES_FILE — path to a cookies.txt exported from a signed-in
      browser (needed when YouTube shows "Sign in to confirm you're not a
      bot" for a video, e.g. the MrBeast test link from a datacenter IP).
  YTDLP_PROXY — e.g. http://user:pass@host:port (residential proxy; the
      other fix for the same bot-check). Datacenter IPs get bot-checked
      on some videos; most videos work without either.

Only the 13 allowed platform hosts are accepted. Files are cached by video
id and pruned oldest-first over CACHE_MAX_MB. Intended for the owner's own
videos or videos they have permission to reuse.
"""
import hashlib
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, unquote, urlencode, urlparse
from urllib.request import Request, urlopen
from urllib.error import HTTPError

PORT = int(os.environ.get("PORT", "8080"))
CACHE_DIR = os.environ.get("CACHE_DIR", os.path.join(os.path.dirname(__file__), "cache"))
CACHE_MAX_MB = int(os.environ.get("CACHE_MAX_MB", "2048"))
COOKIES_FILE = os.environ.get("YTDLP_COOKIES_FILE", "").strip()
ENV_COOKIES_TEXT = os.environ.get("YTDLP_COOKIES", "").strip()
RUNTIME_COOKIES_FILE = os.path.join(CACHE_DIR, "yt_cookies.txt")
PROXY = os.environ.get("YTDLP_PROXY", "").strip()
RUNTIME_PROXY_FILE = os.path.join(CACHE_DIR, "yt_proxy.txt")
YOUTUBE_API_KEY = os.environ.get("YOUTUBE_API_KEY", "").strip()
YOUTUBE_REFERER = os.environ.get("YOUTUBE_REFERER", "https://ahmedfarazrajpoot.github.io/clipsme/").strip()
BROWSER_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
LAST_DOWNLOAD_STATUS = "—"
ALLOWED_YT_ENDPOINTS = {"videos", "channels", "playlistItems", "search"}
PIPED_MIRRORS = [
    "https://pipedapi.kavin.rocks",
    "https://pipedapi.adminforge.de",
    "https://pipedapi.leptons.xyz",
    "https://pipedapi-libre.kavin.rocks",
]
INVIDIOUS_MIRRORS = [
    "https://inv.nadeko.net",
    "https://invidious.privacyredirect.com",
    "https://yt.cdaut.de",
    "https://invidious.nerdvpn.de",
    "https://invidious.fdn.fr",
]
ALLOWED_HOSTS = {
    "www.youtube.com", "youtube.com", "youtu.be", "m.youtube.com",
    "www.tiktok.com", "tiktok.com", "vm.tiktok.com",
    "www.instagram.com", "instagram.com",
    "www.facebook.com", "facebook.com", "fb.watch",
    "x.com", "twitter.com", "www.twitch.tv", "twitch.tv",
    "vimeo.com", "www.vimeo.com",
}
LOCKS = {}
LOCKS_GUARD = threading.Lock()


def video_key(url):
    return hashlib.sha256(url.encode()).hexdigest()[:16]


def active_cookies_info():
    """Return (path, source_label) for runtime cookies. Reads YTDLP_COOKIES_FILE dynamically."""
    env_path = os.environ.get("YTDLP_COOKIES_FILE", "").strip()
    env_ok = bool(env_path and os.path.isfile(env_path) and os.path.getsize(env_path) > 10)
    if not env_ok and ENV_COOKIES_TEXT and not os.path.isfile(RUNTIME_COOKIES_FILE):
        try:
            os.makedirs(CACHE_DIR, exist_ok=True)
            with open(RUNTIME_COOKIES_FILE, "w", encoding="utf-8") as cf:
                cf.write(ENV_COOKIES_TEXT)
        except OSError:
            pass
    rt_ok = bool(os.path.isfile(RUNTIME_COOKIES_FILE) and os.path.getsize(RUNTIME_COOKIES_FILE) > 10)
    if rt_ok and env_ok:
        # Prefer explicit runtime upload if newer than Secret File mount
        if os.path.getmtime(RUNTIME_COOKIES_FILE) > os.path.getmtime(env_path):
            return RUNTIME_COOKIES_FILE, "runtime"
        return env_path, f"env:{env_path}"
    if env_ok:
        return env_path, f"env:{env_path}"
    if rt_ok:
        return RUNTIME_COOKIES_FILE, "runtime"
    return "", "none"


def active_cookies_file():
    path, _ = active_cookies_info()
    return path


def active_proxy_info():
    """Return (proxy_url, source_label). Reads YTDLP_PROXY env and runtime proxy file."""
    env_px = os.environ.get("YTDLP_PROXY", "").strip()
    rt_px = ""
    if os.path.isfile(RUNTIME_PROXY_FILE):
        try:
            with open(RUNTIME_PROXY_FILE, "r", encoding="utf-8") as pf:
                rt_px = pf.read().strip()
        except OSError:
            rt_px = ""
    if rt_px:
        return rt_px, "runtime"
    if env_px:
        return env_px, "env:YTDLP_PROXY"
    return "", "none"


def active_proxy_url():
    px, _ = active_proxy_info()
    return px


def prune_cache():
    try:
        files = [(os.path.join(CACHE_DIR, f), os.path.getmtime(os.path.join(CACHE_DIR, f)))
                 for f in os.listdir(CACHE_DIR) if f.endswith((".mp4", ".webm", ".mkv", ".part"))]
    except FileNotFoundError:
        return
    total = sum(os.path.getsize(p) for p, _ in files)
    if total <= CACHE_MAX_MB * 1024 * 1024:
        return
    for path, _ in sorted(files, key=lambda x: x[1]):
        try:
            os.remove(path)
        except OSError:
            pass
        total -= os.path.getsize(path) if os.path.exists(path) else 0
        if total <= CACHE_MAX_MB * 1024 * 1024:
            break


def _extract_yt_id(url):
    m = re.search(r"(?:youtu\.be/|v=|shorts/|embed/|live/)([A-Za-z0-9_-]{11})", url or "")
    return m.group(1) if m else ""


def _try_mirror_download(yt_id, out_path):
    if not yt_id:
        return False
    hdrs = {"User-Agent": BROWSER_UA, "Accept": "application/json"}
    candidates = []
    for base in PIPED_MIRRORS[:2]:
        try:
            req = Request(f"{base}/streams/{yt_id}", headers=hdrs)
            with urlopen(req, timeout=4) as resp:
                data = json.loads(resp.read().decode("utf-8", "ignore"))
            streams = [s for s in (data.get("videoStreams") or []) if not s.get("videoOnly") and (s.get("mimeType") or "").find("mp4") > -1 and s.get("url")]
            streams.sort(key=lambda s: int(s.get("height") or 0), reverse=True)
            if streams:
                candidates.append(streams[0]["url"])
                break
        except Exception:
            continue
    for base in INVIDIOUS_MIRRORS[:2]:
        if candidates:
            break
        try:
            req = Request(f"{base}/api/v1/videos/{yt_id}", headers=hdrs)
            with urlopen(req, timeout=4) as resp:
                data = json.loads(resp.read().decode("utf-8", "ignore"))
            streams = [s for s in (data.get("formatStreams") or []) if "mp4" in (s.get("type") or "") and s.get("url")]
            if streams:
                candidates.append(streams[-1]["url"])
                break
        except Exception:
            continue
    for stream_url in candidates:
        try:
            tmp_out = out_path + ".mirror.tmp"
            req = Request(stream_url, headers={"User-Agent": BROWSER_UA})
            with urlopen(req, timeout=45) as resp, open(tmp_out, "wb") as wf:
                shutil.copyfileobj(resp, wf)
            if os.path.exists(tmp_out) and os.path.getsize(tmp_out) > 100_000:
                os.replace(tmp_out, out_path)
                return True
            if os.path.exists(tmp_out):
                os.remove(tmp_out)
        except Exception:
            pass
    return False


POT_SCRIPT = "/opt/bgutil/server/build/main.js"
_POT_PROC = None
_POT_LOCK = threading.Lock()
POT_LAST_ERR = ""


def _ytdlp_version():
    try:
        import yt_dlp.version
        return getattr(yt_dlp.version, "__version__", "unknown")
    except Exception:
        pass
    try:
        r = subprocess.run(["yt-dlp", "--version"], capture_output=True, text=True, timeout=10)
        return (r.stdout or "").strip() or "unknown"
    except Exception:
        return "missing"


YTDLP_VERSION = _ytdlp_version()


def ensure_pot_server():
    """Start local bgutil-ytdlp-pot-provider Node server on 127.0.0.1:4416 if installed."""
    global _POT_PROC, POT_LAST_ERR
    if not os.path.isfile(POT_SCRIPT):
        POT_LAST_ERR = "pot script missing"
        return False
    if not shutil.which("node"):
        POT_LAST_ERR = "node missing"
        return False
    with _POT_LOCK:
        if _POT_PROC and _POT_PROC.poll() is None:
            POT_LAST_ERR = ""
            return True
        try:
            _POT_PROC = subprocess.Popen(
                ["node", POT_SCRIPT, "--host", "127.0.0.1", "--port", "4416"],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            for _ in range(30):
                if pot_server_alive():
                    POT_LAST_ERR = ""
                    return True
                if _POT_PROC.poll() is not None:
                    _, serr = _POT_PROC.communicate(timeout=1)
                    POT_LAST_ERR = (serr or f"exited {_POT_PROC.returncode}").strip()[:160]
                    _POT_PROC = None
                    return False
                time.sleep(0.1)
            POT_LAST_ERR = "startup timeout"
        except Exception as exc:
            POT_LAST_ERR = str(exc)[:160]
            _POT_PROC = None
    return pot_server_alive()


def pot_server_alive():
    try:
        with socket.create_connection(("127.0.0.1", 4416), timeout=0.4):
            return True
    except OSError:
        return False


def fetch(url, quality):
    """Download+merge url to cache, return (filename, error)."""
    global LAST_DOWNLOAD_STATUS
    host = (urlparse(url).hostname or "").lower()
    if host not in ALLOWED_HOSTS:
        return None, "host not allowed"
    key = video_key(url + "|" + quality)
    out = os.path.join(CACHE_DIR, f"{key}.mp4")
    if os.path.exists(out) and os.path.getsize(out) > 100_000:
        LAST_DOWNLOAD_STATUS = "OK"
        return out, None
    os.makedirs(CACHE_DIR, exist_ok=True)
    with LOCKS_GUARD:
        lock = LOCKS.setdefault(key, threading.Lock())
    with lock:
        if os.path.exists(out) and os.path.getsize(out) > 100_000:
            LAST_DOWNLOAD_STATUS = "OK"
            return out, None
        cookies_path = active_cookies_file()
        proxy_url = active_proxy_url()
        fmt = (f"bestvideo[height<={quality}][vcodec^=avc1][ext=mp4]+bestaudio[ext=m4a]/"
               f"bestvideo[height<={quality}][ext=mp4]+bestaudio[ext=m4a]/"
               f"bestvideo[height<={quality}]+bestaudio/"
               f"best[height<={quality}]/best")
        is_yt = any(h in host for h in ("youtube.com", "youtu.be"))
        if is_yt:
            ensure_pot_server()
        has_node = bool(shutil.which("node"))
        # Keep fallback bounded (<30s on bot-check) so browser fetch never hangs past HTTP timeout.
        client_attempts = []
        if is_yt:
            if cookies_path:
                client_attempts.append((None, True))
                if proxy_url or pot_server_alive():
                    client_attempts.append(("youtube:player_client=web_safari,web", True))
                client_attempts.append(("youtube:player_client=tv,android_vr", False))
            else:
                client_attempts.extend([
                    (None, False),
                    ("youtube:player_client=tv,android_vr", False),
                    ("youtube:player_client=web_safari,mweb", False),
                ])
        else:
            client_attempts = [(None, bool(cookies_path))]
        last_err = "extractor failed"
        for ext_args, use_cookies in client_attempts:
            cmd = [
                "yt-dlp", "-4", "--no-playlist", "--no-warnings",
                "--socket-timeout", "10",
                "--retries", "2",
                "--no-check-certificates",
                "-f", fmt, "--merge-output-format", "mp4",
                "-o", os.path.join(CACHE_DIR, f"{key}.%(ext)s"),
            ]
            if is_yt and has_node:
                cmd += ["--js-runtimes", "node"]
            if ext_args is None or "web" in ext_args:
                cmd += ["--user-agent", BROWSER_UA]
            if ext_args:
                cmd += ["--extractor-args", ext_args]
            if use_cookies and cookies_path:
                cmd += ["--cookies", cookies_path]
            if proxy_url:
                cmd += ["--proxy", proxy_url]
            cmd += ["--", url]
            try:
                run = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
            except subprocess.TimeoutExpired:
                LAST_DOWNLOAD_STATUS = "Error"
                return None, "extractor timed out (10 min)"
            if run.returncode == 0 and os.path.exists(out) and os.path.getsize(out) >= 100_000:
                prune_cache()
                LAST_DOWNLOAD_STATUS = "OK"
                return out, None
            err = (run.stderr or "").strip().splitlines()
            if any("Sign in to confirm" in line for line in err):
                last_err = "YouTube bot-check for this video — needs cookies or a residential proxy (see README)"
                continue
            last_err = (err[-1] if err else "extractor failed")[:200]
            if not is_yt:
                break
        if is_yt and _try_mirror_download(_extract_yt_id(url), out):
            prune_cache()
            LAST_DOWNLOAD_STATUS = "OK"
            return out, None
        LAST_DOWNLOAD_STATUS = "Bot-check" if "bot-check" in last_err.lower() else "Error"
        return None, last_err


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        sys.stderr.write("%s - %s\n" % (self.address_string(), a[0] % a[1:]))

    def _json(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, X-API-Key, X-Goog-Api-Key")
        self.end_headers()

    def do_POST(self):
        u = urlparse(self.path)
        if u.path == "/upload":
            length = int(self.headers.get("Content-Length") or "0")
            if length <= 0 or length > 52428800:
                return self._json(400, {"error": "invalid upload size"})
            raw = self.rfile.read(length)
            key = hashlib.sha256(raw).hexdigest()[:16]
            os.makedirs(CACHE_DIR, exist_ok=True)
            out = os.path.join(CACHE_DIR, f"{key}.mp4")
            with open(out, "wb") as wf:
                wf.write(raw)
            prune_cache()
            return self._json(200, {"ok": True, "file": f"{key}.mp4", "bytes": len(raw)})
        if u.path == "/proxy":
            length = int(self.headers.get("Content-Length") or "0")
            if length <= 0 or length > 8192:
                return self._json(400, {"error": "invalid payload size"})
            try:
                body = self.rfile.read(length).decode("utf-8", "ignore")
                data = json.loads(body) if body.strip().startswith("{") else {"proxy": body}
            except Exception:
                return self._json(400, {"error": "invalid JSON body"})
            if data.get("clear"):
                if os.path.exists(RUNTIME_PROXY_FILE):
                    try:
                        os.remove(RUNTIME_PROXY_FILE)
                    except OSError:
                        pass
                px, px_src = active_proxy_info()
                return self._json(200, {"ok": True, "proxySaved": bool(px), "proxySource": px_src})
            px_val = str(data.get("proxy") or "").strip()
            if not re.match(r"^(https?|socks[45]h?)://[^\s]+$", px_val, re.I):
                return self._json(400, {"error": "enter a valid proxy URL (http://, https://, or socks5://)"})
            os.makedirs(CACHE_DIR, exist_ok=True)
            with open(RUNTIME_PROXY_FILE, "w", encoding="utf-8") as pf:
                pf.write(px_val + "\n")
            try:
                os.chmod(RUNTIME_PROXY_FILE, 0o600)
            except OSError:
                pass
            px, px_src = active_proxy_info()
            return self._json(200, {"ok": True, "proxySaved": bool(px), "proxySource": px_src})
        if u.path != "/cookies":
            return self._json(404, {"error": "not found"})
        length = int(self.headers.get("Content-Length") or "0")
        if length <= 0 or length > 524288:
            return self._json(400, {"error": "invalid payload size"})
        try:
            body = self.rfile.read(length).decode("utf-8", "ignore")
            data = json.loads(body) if body.strip().startswith("{") else {"cookies": body}
        except Exception:
            return self._json(400, {"error": "invalid JSON body"})
        env_path = os.environ.get("YTDLP_COOKIES_FILE", "").strip()
        if data.get("clear"):
            for p in (RUNTIME_COOKIES_FILE, env_path):
                if p and os.path.exists(p):
                    try:
                        os.remove(p)
                    except OSError:
                        pass
            cpath, csrc = active_cookies_info()
            saved = bool(cpath)
            return self._json(200, {"ok": True, "cookiesSaved": saved, "cookies_saved": saved, "cookiesSource": csrc})
        txt = str(data.get("cookies") or "").strip()
        if len(txt) < 16:
            return self._json(400, {"error": "paste valid Netscape youtube.com cookies text"})
        written_path = ""
        if env_path:
            try:
                os.makedirs(os.path.dirname(env_path) or ".", exist_ok=True)
                with open(env_path, "w", encoding="utf-8") as cf:
                    cf.write(txt + "\n")
                try:
                    os.chmod(env_path, 0o600)
                except OSError:
                    pass
                written_path = env_path
            except OSError:
                written_path = ""
        if not written_path:
            os.makedirs(CACHE_DIR, exist_ok=True)
            with open(RUNTIME_COOKIES_FILE, "w", encoding="utf-8") as cf:
                cf.write(txt + "\n")
            try:
                os.chmod(RUNTIME_COOKIES_FILE, 0o600)
            except OSError:
                pass
            written_path = RUNTIME_COOKIES_FILE
        cpath, csrc = active_cookies_info()
        return self._json(200, {"ok": True, "cookiesSaved": bool(cpath), "cookies_saved": bool(cpath), "cookiesSource": csrc})

    def do_DELETE(self):
        u = urlparse(self.path)
        if u.path == "/proxy":
            try:
                if os.path.exists(RUNTIME_PROXY_FILE):
                    os.remove(RUNTIME_PROXY_FILE)
            except OSError:
                pass
            px, px_src = active_proxy_info()
            return self._json(200, {"ok": True, "proxySaved": bool(px), "proxySource": px_src})
        if u.path != "/cookies":
            return self._json(404, {"error": "not found"})
        try:
            if os.path.exists(RUNTIME_COOKIES_FILE):
                os.remove(RUNTIME_COOKIES_FILE)
        except OSError:
            pass
        saved = bool(active_cookies_file())
        return self._json(200, {"ok": True, "cookiesSaved": saved, "cookies_saved": saved})

    def _yt_api(self, q):
        endpoint = (q.get("endpoint") or [""])[0].strip()
        if endpoint not in ALLOWED_YT_ENDPOINTS:
            return self._json(400, {"error": {"message": "invalid YouTube endpoint"}})
        if not YOUTUBE_API_KEY:
            return self._json(503, {"error": {"message": "API key not connected on server", "errors": [{"reason": "serverKeyMissing"}]}})
        fwd = []
        for k, vals in q.items():
            if k in ("endpoint", "key"):
                continue
            for v in vals:
                fwd.append((k, v))
        fwd.append(("key", YOUTUBE_API_KEY))
        target = f"https://www.googleapis.com/youtube/v3/{endpoint}?{urlencode(fwd)}"
        req = Request(target, headers={"Referer": YOUTUBE_REFERER, "Accept": "application/json"})
        try:
            with urlopen(req, timeout=15) as resp:
                raw = resp.read()
                status = resp.status
        except HTTPError as he:
            raw = he.read()
            status = he.code
        except Exception as exc:
            return self._json(502, {"error": {"message": f"upstream YouTube API error: {exc}"}})
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        u = urlparse(self.path)
        if u.path == "/health":
            cpath, csrc = active_cookies_info()
            saved = bool(cpath)
            px, px_src = active_proxy_info()
            return self._json(200, {
                "ok": True,
                "ytApi": bool(YOUTUBE_API_KEY),
                "cookiesSaved": saved,
                "cookies_saved": saved,
                "cookiesSource": csrc,
                "cookiesPathSet": bool(os.environ.get("YTDLP_COOKIES_FILE", "").strip()),
                "proxySaved": bool(px),
                "proxySource": px_src,
                "potProvider": pot_server_alive(),
                "hasNode": bool(shutil.which("node")),
                "hasPotScript": os.path.isfile(POT_SCRIPT),
                "potErr": POT_LAST_ERR,
                "ytdlpVersion": YTDLP_VERSION,
                "lastDownload": LAST_DOWNLOAD_STATUS,
            })
        if u.path == "/yt-api":
            return self._yt_api(parse_qs(u.query))
        if u.path == "/download":
            q = parse_qs(u.query)
            url = (q.get("url") or [""])[0]
            quality = (q.get("quality") or ["720"])[0]
            if not re.fullmatch(r"\d{3,4}", quality):
                quality = "720"
            if not url:
                return self._json(400, {"error": "missing url"})
            path, err = fetch(url, quality)
            if not path:
                return self._json(502, {"error": err or "no route answered"})
            name = os.path.basename(path)
            proto = self.headers.get("X-Forwarded-Proto", "http")
            host = self.headers.get("Host", f"127.0.0.1:{PORT}")
            self.send_response(302)
            self.send_header("Location", f"{proto}://{host}/file/{quote(name)}")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        m = re.fullmatch(r"/file/([0-9a-f]{16}\.mp4)", u.path)
        if m:
            path = os.path.join(CACHE_DIR, m.group(1))
            if not os.path.exists(path):
                return self._json(404, {"error": "file not found"})
            size = os.path.getsize(path)
            self.send_response(200)
            self.send_header("Content-Type", "video/mp4")
            self.send_header("Content-Length", str(size))
            self.send_header("Content-Disposition",
                             f'attachment; filename="{m.group(1)}"')
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            with open(path, "rb") as f:
                shutil.copyfileobj(f, self.wfile)
            return
        return self._json(404, {"error": "not found"})


if __name__ == "__main__":
    pot_ok = ensure_pot_server()
    print(f"clipsme extractor listening on :{PORT} (cache {CACHE_DIR}, pot={pot_ok})", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
