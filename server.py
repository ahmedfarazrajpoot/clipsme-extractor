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
import array
import hashlib
import hmac
import importlib.util
import json
import math
import os
import platform
import re
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import xml.etree.ElementTree as ET
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, unquote, urlencode, urlparse
from urllib.request import HTTPHandler, HTTPSHandler, ProxyHandler, Request, build_opener, urlopen
from urllib.error import HTTPError

PORT = int(os.environ.get("PORT", "8080"))
MAX_ACTIVE_REQUESTS = max(1, int(os.environ.get("MAX_ACTIVE_REQUESTS", "6")))
RATE_LIMIT_PER_MIN = max(1, int(os.environ.get("RATE_LIMIT_PER_MIN", "60")))
YOUTUBE_DAILY_BUDGET = max(0, int(os.environ.get("YOUTUBE_DAILY_BUDGET", "8000")))
MAX_CLIP_SECONDS = max(1, int(os.environ.get("MAX_CLIP_SECONDS", "900")))
MAX_OUTPUT_BYTES = max(1, int(os.environ.get("MAX_OUTPUT_BYTES", str(256 * 1024 * 1024))))
FILE_LINK_TTL_SECONDS = 300
FILE_SIGNING_KEY = os.environ.get("CLIPSME_FILE_SIGNING_KEY", "").strip().encode() or secrets.token_bytes(32)
CACHE_DIR = os.environ.get("CACHE_DIR", os.path.join(os.path.dirname(__file__), "cache"))
CACHE_MAX_MB = int(os.environ.get("CACHE_MAX_MB", "2048"))
ENABLE_MIRRORS = os.environ.get("ENABLE_MIRRORS") == "1"
ENABLE_RUNTIME_SETTINGS = os.environ.get("ENABLE_RUNTIME_SETTINGS") == "1"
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
import weakref
LOCKS = weakref.WeakValueDictionary()
LOCKS_GUARD = threading.Lock()
RUNTIME_CFG_LOCK = threading.Lock()
ADMIN_ORIGINS = {"https://ahmedfarazrajpoot.github.io", "https://clipsme.vercel.app",
                 "http://127.0.0.1:8787", "http://localhost:8787"}
_limits_lock = threading.Lock()
_request_counts = {}
_request_minute = -1
_quota_day = -1
_quota_used = 0


class ExtractorHTTPServer(ThreadingHTTPServer):
    def __init__(self, address, handler):
        super().__init__(address, handler)
        self.request_slots = threading.BoundedSemaphore(MAX_ACTIVE_REQUESTS)

    def get_request(self):
        connection, address = super().get_request()
        connection.settimeout(20)
        return connection, address

    def process_request(self, request, client_address):
        if not self.request_slots.acquire(blocking=False):
            try:
                # Drain a normal request header before closing, with a small bound on time and bytes.
                request.settimeout(0.2)
                request.recv(4096)
                request.sendall(b"HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nRetry-After: 5\r\nContent-Length: 0\r\n\r\n")
            except OSError:
                pass
            finally:
                self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.request_slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.request_slots.release()


def _accept_public_request(address):
    global _request_minute
    minute = int(time.monotonic() // 60)
    with _limits_lock:
        if minute != _request_minute:
            _request_counts.clear()
            _request_minute = minute
        if address not in _request_counts and len(_request_counts) >= 1000:
            return False
        count = _request_counts.get(address, 0)
        if count >= RATE_LIMIT_PER_MIN:
            return False
        _request_counts[address] = count + 1
        return True


def _charge_youtube_request(endpoint):
    global _quota_day, _quota_used
    day = int(time.time() // 86400)
    cost = 100 if endpoint == "search" else 1
    with _limits_lock:
        if day != _quota_day:
            _quota_used = 0
            _quota_day = day
        if _quota_used + cost > YOUTUBE_DAILY_BUDGET:
            return False
        _quota_used += cost
        return True


def video_key(url):
    return hashlib.sha256(url.encode()).hexdigest()[:16]


def active_cookies_info():
    """Return (path, source_label) for runtime cookies. Reads YTDLP_COOKIES_FILE dynamically."""
    env_path = os.environ.get("YTDLP_COOKIES_FILE", "").strip()
    env_ok = bool(env_path and os.path.isfile(env_path) and os.path.getsize(env_path) > 10)
    if not ENABLE_RUNTIME_SETTINGS:
        return (env_path, "env-secret") if env_ok else ("", "none")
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
        return env_path, "env-secret"
    if env_ok:
        return env_path, "env-secret"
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
    if ENABLE_RUNTIME_SETTINGS and os.path.isfile(RUNTIME_PROXY_FILE):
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


def _get_lock(name):
    with LOCKS_GUARD:
        return LOCKS.setdefault(name, threading.Lock())


def prune_cache():
    now = time.time()
    try:
        entries = os.listdir(CACHE_DIR)
    except FileNotFoundError:
        return
    files = []
    for f in entries:
        p = os.path.join(CACHE_DIR, f)
        try:
            if not os.path.isfile(p):
                continue
            st = os.stat(p)
        except OSError:
            continue
        if f.endswith((".tmp", ".part", ".tmp.mp4", ".it.v.mp4", ".it.a.m4a")) and now - st.st_mtime > 1800:
            try:
                os.remove(p)
            except OSError:
                pass
            continue
        if f.endswith((".mp4", ".webm", ".mkv")) and not f.endswith((".tmp.mp4", ".it.v.mp4")):
            files.append((p, st.st_mtime, st.st_size))
    total = sum(sz for _, _, sz in files)
    if total <= CACHE_MAX_MB * 1024 * 1024:
        return
    for path, _, sz in sorted(files, key=lambda x: x[1]):
        try:
            os.remove(path)
            total -= sz
        except OSError:
            pass
        if total <= CACHE_MAX_MB * 1024 * 1024:
            break


def _extract_yt_id(url):
    try:
        parsed = urlparse(url or "")
        host = parsed.hostname or ""
    except ValueError:
        return ""
    if parsed.scheme not in ("http", "https"):
        return ""
    parts = parsed.path.strip("/").split("/")
    if host in ("youtu.be", "www.youtu.be"):
        key = parts[0]
    elif host in ("youtube.com", "youtube-nocookie.com") or host.endswith((".youtube.com", ".youtube-nocookie.com")):
        key = parts[1] if len(parts)>1 and parts[0] in ("shorts","embed","live","v") else (parse_qs(parsed.query).get("v") or [""])[0]
    else:
        return ""
    return key if re.fullmatch(r"[A-Za-z0-9_-]{11}",key) else ""


_IT_VISITOR_VAL = ""
_IT_VISITOR_AT = 0.0
_IT_CONSENT_COOKIE = "CONSENT=YES+cb; SOCS=CAESEwgDEgk0OTM1MDE2NzEaAmVuIAEaBgiA_LyoBg; YSC=DwKYExXM6hI; VISITOR_INFO1_LIVE=oFPXFMrLYLo"
_IT_CLIENTS = [
    {
        "clientName": "ANDROID",
        "clientVersion": "20.10.38",
        "userAgent": "com.google.android.youtube/20.10.38 (Linux; U; Android 11) gzip",
        "apiKey": "AIzaSyA8eiZmM1FaDVjRy-df2KTyQ_vz_yYM39w",
        "clientId": "3",
    },
    {
        "clientName": "ANDROID_VR",
        "clientVersion": "1.65.10",
        "userAgent": "com.google.android.apps.youtube.vr.oculus/1.65.10 (Linux; U; Android 12L; eureka-user Build/SQ3A.220605.009.A1) gzip",
        "apiKey": "",
        "clientId": "28",
    },
    {
        "clientName": "WEB",
        "clientVersion": "2.20260508.01.0",
        "userAgent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/148.0.0.0 Safari/537.36",
        "apiKey": "AIzaSyAO_FJ2SlqU8Q4STEHLGCilw_Y9_11qcW8",
        "clientId": "1",
        "isWeb": True,
    },
]


def _it_opener(proxy_url=""):
    if proxy_url and proxy_url.lower().startswith(("http://", "https://")):
        return build_opener(ProxyHandler({"http": proxy_url, "https": proxy_url}))
    return None


def _http_open(opener, req, timeout=10):
    return opener.open(req, timeout=timeout) if opener is not None else urlopen(req, timeout=timeout)


def _it_visitor_data(opener):
    global _IT_VISITOR_VAL, _IT_VISITOR_AT
    now = time.time()
    if _IT_VISITOR_VAL and now - _IT_VISITOR_AT < 14400:
        return _IT_VISITOR_VAL
    try:
        req = Request(
            "https://www.youtube.com",
            headers={
                "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.4 Safari/605.1.15",
                "Accept-Language": "en-US,en;q=0.9",
            },
        )
        html = _http_open(opener, req, timeout=4).read(500_000).decode("utf-8", "ignore")
        m = re.search(r'"visitorData"\s*:\s*"([^"]+)"', html)
        if m:
            _IT_VISITOR_VAL = unquote(m.group(1))
            _IT_VISITOR_AT = now
            return _IT_VISITOR_VAL
    except Exception:
        pass
    return _IT_VISITOR_VAL


def _netscape_cookie_header(cookies_path):
    if not cookies_path or not os.path.isfile(cookies_path):
        return ""
    pairs = []
    try:
        with open(cookies_path, "r", encoding="utf-8", errors="ignore") as f:
            for line in f:
                s = line.strip()
                if not s or s.startswith("#"):
                    continue
                cols = s.split("\t")
                if len(cols) >= 7 and "youtube.com" in cols[0]:
                    pairs.append(f"{cols[5]}={cols[6]}")
    except OSError:
        return ""
    return "; ".join(pairs)


def _sapisid_hash(cookie_str):
    def get_val(name):
        m = re.search(rf"(?:^|;\s*){re.escape(name)}=([^;]+)", cookie_str)
        return m.group(1).strip() if m else ""
    sid = get_val("SAPISID")
    if not sid:
        return ""
    s1 = get_val("__Secure-1PAPISID") or sid
    s3 = get_val("__Secure-3PAPISID") or sid
    ts = int(time.time())
    origin = "https://www.youtube.com"
    h = lambda k: hashlib.sha1(f"{ts} {k} {origin}".encode()).hexdigest()
    return f"SAPISIDHASH {ts}_{h(sid)}_u SAPISID1PHASH {ts}_{h(s1)}_u SAPISID3PHASH {ts}_{h(s3)}_u"


def _it_stream_save(opener, stream_url, ua, out_path):
    req = Request(stream_url, headers={"User-Agent": ua, "Origin": "https://www.youtube.com", "Referer": "https://www.youtube.com/"})
    started = time.monotonic()
    total = 0
    with _http_open(opener, req, timeout=15) as resp, open(out_path, "wb") as wf:
        while True:
            chunk = resp.read(65536)
            if not chunk:
                break
            total += len(chunk)
            if total > MAX_OUTPUT_BYTES:
                return False
            wf.write(chunk)
            elapsed = time.monotonic() - started
            if elapsed > 35 or (elapsed >= 4 and total < 1_000_000):
                return False
    return os.path.exists(out_path) and os.path.getsize(out_path) > 50_000


def _try_innertube_2amb(yt_id, quality, out_path, cookies_path="", proxy_url=""):
    """GitHub Krainium/kkdai 2AMB InnerTube extraction (sdkless ANDROID_VR/ANDROID + optional WEB SAPISIDHASH)."""
    if not yt_id:
        return False, ""
    if proxy_url and not proxy_url.lower().startswith(("http://", "https://")):
        return False, ""
    opener = _it_opener(proxy_url)
    visitor = _it_visitor_data(opener)
    max_h = int(quality or 720)
    cookie_hdr = _netscape_cookie_header(cookies_path) if cookies_path else ""
    has_ffmpeg = bool(shutil.which("ffmpeg"))
    last_reason = ""
    for cl in _IT_CLIENTS:
        is_web = bool(cl.get("isWeb"))
        if is_web and not cookie_hdr:
            continue
        ctx_client = {
            "clientName": cl["clientName"],
            "clientVersion": cl["clientVersion"],
            "userAgent": cl["userAgent"],
            "hl": "en",
            "timeZone": "UTC",
            "utcOffsetMinutes": 0,
        }
        if visitor:
            ctx_client["visitorData"] = visitor
        if is_web:
            ctx_client.update({"platform": "DESKTOP", "browserName": "Chrome", "browserVersion": "148.0.7778.96", "osName": "Windows", "osVersion": "10.0"})
        body = {
            "videoId": yt_id,
            "params": "2AMB",
            "context": {"client": ctx_client},
            "playbackContext": {"contentPlaybackContext": {"html5Preference": "HTML5_PREF_WANTS"}},
            "racyCheckOk": True,
            "contentCheckOk": True,
        }
        hdrs = {
            "Content-Type": "application/json",
            "User-Agent": cl["userAgent"],
            "X-YouTube-Client-Name": cl["clientId"],
            "X-YouTube-Client-Version": cl["clientVersion"],
            "Origin": "https://www.youtube.com",
            "Referer": "https://www.youtube.com/",
            "Cookie": cookie_hdr if (is_web and cookie_hdr) else _IT_CONSENT_COOKIE,
        }
        if visitor:
            hdrs["X-Goog-Visitor-Id"] = visitor
        if is_web and cookie_hdr:
            sh = _sapisid_hash(cookie_hdr)
            if sh:
                hdrs["Authorization"] = sh
                hdrs["X-Origin"] = "https://www.youtube.com"
                hdrs["X-Goog-AuthUser"] = "0"
        try:
            api_url = f"https://www.youtube.com/youtubei/v1/player?key={cl['apiKey']}&prettyPrint=false"
            req = Request(api_url, data=json.dumps(body).encode(), headers=hdrs)
            data = json.loads(_http_open(opener, req, timeout=12).read().decode("utf-8", "ignore"))
        except Exception as exc:
            last_reason = str(exc)[:120]
            continue
        ps = data.get("playabilityStatus") or {}
        if ps.get("status") != "OK":
            last_reason = str(ps.get("reason") or ps.get("status") or "")[:160]
            continue
        sd = data.get("streamingData") or {}
        muxed = [f for f in (sd.get("formats") or []) if f.get("url") and "mp4" in (f.get("mimeType") or "")]
        adaptive = [f for f in (sd.get("adaptiveFormats") or []) if f.get("url")]
        videos = [f for f in adaptive if (f.get("mimeType") or "").startswith("video/mp4") and int(f.get("height") or 0) <= max_h]
        if not videos:
            videos = [f for f in adaptive if (f.get("mimeType") or "").startswith("video/mp4")]
        videos.sort(key=lambda f: (1 if "avc1" in (f.get("mimeType") or "") else 0, int(f.get("height") or 0), int(f.get("bitrate") or 0)), reverse=True)
        audios = [f for f in adaptive if (f.get("mimeType") or "").startswith("audio/mp4")]
        audios.sort(key=lambda f: int(f.get("bitrate") or 0), reverse=True)
        if has_ffmpeg and videos and audios:
            v_tmp, a_tmp, m_tmp = out_path + ".it.v.mp4", out_path + ".it.a.m4a", out_path + ".it.tmp.mp4"
            try:
                if _it_stream_save(opener, videos[0]["url"], cl["userAgent"], v_tmp) and _it_stream_save(opener, audios[0]["url"], cl["userAgent"], a_tmp):
                    res = subprocess.run(
                        ["ffmpeg", "-y", "-i", v_tmp, "-i", a_tmp, "-c", "copy", "-movflags", "+faststart", m_tmp],
                        capture_output=True, text=True, timeout=180,
                    )
                    if res.returncode == 0 and os.path.exists(m_tmp) and os.path.getsize(m_tmp) >= 100_000:
                        os.replace(m_tmp, out_path)
                        return True, ""
            except Exception as exc:
                last_reason = str(exc)[:120]
            finally:
                for p in (v_tmp, a_tmp, m_tmp):
                    if os.path.exists(p):
                        try:
                            os.remove(p)
                        except OSError:
                            pass
        if muxed:
            muxed.sort(key=lambda f: int(f.get("height") or 0), reverse=True)
            m_tmp = out_path + ".it.mux.mp4"
            try:
                if _it_stream_save(opener, muxed[0]["url"], cl["userAgent"], m_tmp) and os.path.getsize(m_tmp) >= 100_000:
                    os.replace(m_tmp, out_path)
                    return True, ""
            except Exception as exc:
                last_reason = str(exc)[:120]
            finally:
                if os.path.exists(m_tmp):
                    try:
                        os.remove(m_tmp)
                    except OSError:
                        pass
    return False, last_reason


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


WARP_DIR = os.path.join(CACHE_DIR, "warp")
WARP_SOCKS_PORT = 1080
WARP_HTTP_PORT = 1081
_WARP_PROC = None
_WARP_LOCK = threading.Lock()
WARP_LAST_ERR = ""
LAST_IT_REASON = ""


def warp_alive():
    try:
        with socket.create_connection(("127.0.0.1", WARP_HTTP_PORT), timeout=0.4):
            return True
    except OSError:
        return False


def ensure_warp_proxy():
    """Userspace Cloudflare WARP SOCKS5/HTTP tunnel (wgcf + wireproxy) — no root/NET_ADMIN needed."""
    global _WARP_PROC, WARP_LAST_ERR
    if warp_alive():
        WARP_LAST_ERR = ""
        return True
    if platform.system() != "Linux" or platform.machine().lower() not in ("x86_64", "amd64"):
        WARP_LAST_ERR = f"unsupported {platform.system()}/{platform.machine()}"
        return False
    with _WARP_LOCK:
        if warp_alive():
            WARP_LAST_ERR = ""
            return True
        if _WARP_PROC and _WARP_PROC.poll() is None:
            for _ in range(25):
                if warp_alive():
                    WARP_LAST_ERR = ""
                    return True
                time.sleep(0.2)
            return warp_alive()
        try:
            os.makedirs(WARP_DIR, exist_ok=True)
            wgcf_bin = shutil.which("wgcf")
            wp_bin = shutil.which("wireproxy")
            if not wgcf_bin or not wp_bin:
                WARP_LAST_ERR = "Configure YTDLP_PROXY or install verified wgcf and wireproxy binaries"
                return False
            prof = os.path.join(WARP_DIR, "wgcf-profile.conf")
            if not os.path.isfile(prof):
                r1 = subprocess.run([wgcf_bin, "register", "--accept-tos"], cwd=WARP_DIR, capture_output=True, text=True, timeout=25)
                if r1.returncode != 0 and not os.path.isfile(os.path.join(WARP_DIR, "wgcf-account.toml")):
                    WARP_LAST_ERR = f"wgcf register: {(r1.stderr or r1.stdout or '')[:120]}"
                    return False
                r2 = subprocess.run([wgcf_bin, "generate", "--keepalive"], cwd=WARP_DIR, capture_output=True, text=True, timeout=20)
                if not os.path.isfile(prof):
                    WARP_LAST_ERR = f"wgcf generate: {(r2.stderr or r2.stdout or '')[:120]}"
                    return False
            wp_conf = os.path.join(WARP_DIR, "wireproxy.conf")
            raw_lines = []
            with open(prof, "r", encoding="utf-8", errors="ignore") as pf:
                for ln in pf:
                    s = ln.strip()
                    if s.startswith("Address = ") and "," in s:
                        # Prefer IPv4 CIDR on containers lacking outbound IPv6
                        ipv4 = [p.strip() for p in s.split("=", 1)[1].split(",") if ":" not in p]
                        if ipv4:
                            raw_lines.append("Address = " + ipv4[0])
                            continue
                    if s.startswith("AllowedIPs = ") and "," in s:
                        ipv4_a = [p.strip() for p in s.split("=", 1)[1].split(",") if ":" not in p]
                        if ipv4_a:
                            raw_lines.append("AllowedIPs = " + ipv4_a[0])
                            continue
                    raw_lines.append(ln.rstrip("\r\n"))
            raw_lines.extend([
                "",
                "[Resolve]",
                "ResolveStrategy = ipv4",
                "",
                "[Socks5]",
                f"BindAddress = 127.0.0.1:{WARP_SOCKS_PORT}",
                "",
                "[http]",
                f"BindAddress = 127.0.0.1:{WARP_HTTP_PORT}",
                "",
            ])
            with open(wp_conf, "w", encoding="utf-8") as wf:
                wf.write("\n".join(raw_lines))
            _WARP_PROC = subprocess.Popen(
                [wp_bin, "-c", wp_conf],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            for _ in range(35):
                if warp_alive():
                    WARP_LAST_ERR = ""
                    return True
                if _WARP_PROC.poll() is not None:
                    _, serr = _WARP_PROC.communicate(timeout=1)
                    WARP_LAST_ERR = (serr or f"wireproxy exit {_WARP_PROC.returncode}").strip()[:160]
                    _WARP_PROC = None
                    return False
                time.sleep(0.2)
            WARP_LAST_ERR = "wireproxy bind timeout"
        except Exception as exc:
            WARP_LAST_ERR = str(exc)[:160]
            _WARP_PROC = None
    return warp_alive()


def reset_warp_proxy():
    global _WARP_PROC
    with _WARP_LOCK:
        if _WARP_PROC and _WARP_PROC.poll() is None:
            try:
                _WARP_PROC.terminate()
                _WARP_PROC.wait(timeout=2)
            except Exception:
                try:
                    _WARP_PROC.kill()
                except Exception:
                    pass
        _WARP_PROC = None
    return ensure_warp_proxy()


def _run_download(cmd, url, cookies_path=""):
    # yt-dlp writes its cookie jar back on exit. Render Secret Files can be
    # read-only, and concurrent downloads must not rewrite each other's jar.
    with tempfile.TemporaryDirectory() as work:
        if cookies_path:
            jar = os.path.join(work, "cookies.txt")
            shutil.copyfile(cookies_path, jar)
            # The public download endpoint must not expose restricted videos
            # accessible only to the configured account.
            cmd = cmd + ["--cookies", jar, "--match-filters", "availability=public",
                         "--match-filters", "availability=unlisted"]
        return subprocess.run(cmd + ["--", url], capture_output=True, text=True, timeout=600)


def _region_unavailable(reason):
    return bool(re.search(r"(?:not (?:made (?:this |the )?video )?available|unavailable|blocked) in (?:your|this) (?:country|region)|geo[- ]restricted", reason or "", re.I))


def _source_host(url):
    try:
        parsed = urlparse(url)
        if parsed.scheme in ("http","https") and parsed.username is None and parsed.port in (None,80,443):
            return parsed.hostname or ""
    except (ValueError, TypeError, AttributeError):
        pass
    return ""


def fetch(url, quality):
    """Download+merge url to cache, return (filename, error)."""
    global LAST_DOWNLOAD_STATUS, LAST_IT_REASON
    host = _source_host(url)
    if host not in ALLOWED_HOSTS:
        return None, "host not allowed"
    key = video_key(url + "|" + quality)
    out = os.path.join(CACHE_DIR, f"{key}.mp4")
    if os.path.exists(out) and os.path.getsize(out) > 100_000:
        LAST_DOWNLOAD_STATUS = "OK"
        return out, None
    os.makedirs(CACHE_DIR, exist_ok=True)
    lock = _get_lock(key)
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
        warp_socks = ""
        if is_yt:
            yt_id = _extract_yt_id(url)
            it_ok, it_reason = _try_innertube_2amb(yt_id, quality, out, proxy_url=proxy_url)
            LAST_IT_REASON = it_reason
            if it_ok:
                prune_cache()
                LAST_DOWNLOAD_STATUS = "OK"
                return out, None
            if _region_unavailable(it_reason):
                LAST_DOWNLOAD_STATUS = "Region unavailable"
                return None, "Video unavailable in this region"
            ensure_pot_server()
        has_node = bool(shutil.which("node"))
        client_attempts = []
        if is_yt:
            if cookies_path:
                client_attempts.append((None, True))
                if proxy_url or pot_server_alive():
                    client_attempts.append(("youtube:player_client=web_safari,web", True))
                if pot_server_alive():
                    client_attempts.append(("youtube:player_client=mweb", True))
                client_attempts.append(("youtube:player_client=tv,android_vr", False))
                if pot_server_alive():
                    client_attempts.append(("youtube:player_client=mweb,web_embedded", False))
            else:
                client_attempts.extend([
                    (None, False),
                    ("youtube:player_client=tv,android_vr", False),
                    ("youtube:player_client=web_safari,mweb", False),
                ])
        else:
            client_attempts = [(None, False)]
        last_err = "extractor failed"
        bot_check = False
        for ext_args, use_cookies in client_attempts:
            # Try configured credentials on the configured connection first.
            # Auto-WARP is an anonymous fallback only, never a reason to
            # silently discard the configured jar on authenticated attempts.
            if is_yt and not use_cookies and not proxy_url and not warp_socks and ensure_warp_proxy():
                warp_http = f"http://127.0.0.1:{WARP_HTTP_PORT}"
                warp_socks = f"socks5h://127.0.0.1:{WARP_SOCKS_PORT}"
                it_ok2, it_reason2 = _try_innertube_2amb(yt_id, quality, out, cookies_path="", proxy_url=warp_http)
                if not it_ok2 and it_reason2 and "timed out" in it_reason2.lower():
                    if reset_warp_proxy():
                        it_ok2, it_reason2 = _try_innertube_2amb(yt_id, quality, out, cookies_path="", proxy_url=warp_http)
                if it_reason2:
                    LAST_IT_REASON = "warp:" + it_reason2
                if it_ok2:
                    prune_cache()
                    LAST_DOWNLOAD_STATUS = "OK"
                    return out, None
            cmd = [
                "yt-dlp", "-4", "--ignore-config", "--no-playlist", "--no-warnings",
                "--socket-timeout", "10",
                "--retries", "2",
                "--concurrent-fragments", "8",
                "--max-filesize", str(MAX_OUTPUT_BYTES), "-f", fmt, "--merge-output-format", "mp4",
                "-o", os.path.join(CACHE_DIR, f"{key}.%(ext)s"),
            ]
            if is_yt and has_node:
                cmd += ["--js-runtimes", "node"]
            if ext_args is None or ("web" in ext_args and "safari" not in ext_args):
                cmd += ["--user-agent", BROWSER_UA]
            if ext_args:
                cmd += ["--extractor-args", ext_args]
            effective_proxy = proxy_url or warp_socks
            if effective_proxy:
                cmd += ["--proxy", effective_proxy]
            try:
                run = _run_download(cmd, url, cookies_path if use_cookies else "")
            except OSError:
                last_err = "Could not start the extractor or read its configuration"
                continue
            except subprocess.TimeoutExpired:
                LAST_DOWNLOAD_STATUS = "Error"
                return None, "extractor timed out (10 min)"
            if run.returncode == 0 and os.path.exists(out) and os.path.getsize(out) >= 100_000:
                prune_cache()
                LAST_DOWNLOAD_STATUS = "OK"
                return out, None
            err = (run.stderr or "").strip().splitlines()
            if is_yt and any(_region_unavailable(line) for line in err):
                LAST_DOWNLOAD_STATUS = "Region unavailable"
                return None, "Video unavailable in this region"
            if is_yt and any(re.search(r"sign in to confirm.*bot", line, re.I) for line in err):
                bot_check = True
                continue
            last_err = (err[-1] if err else "extractor failed")[:200]
            if not is_yt:
                break
        if ENABLE_MIRRORS and is_yt and _try_mirror_download(_extract_yt_id(url), out):
            prune_cache()
            LAST_DOWNLOAD_STATUS = "OK"
            return out, None
        if bot_check:
            last_err = "YouTube bot-check"
        LAST_DOWNLOAD_STATUS = "Bot-check" if bot_check else "Error"
        return None, last_err


def _has_mod(name):
    try:
        return importlib.util.find_spec(name) is not None
    except Exception:
        return False


RUNTIME_AI_KEYS_FILE = os.path.join(CACHE_DIR, "ai_keys.json")


def _load_runtime_ai_keys():
    if not ENABLE_RUNTIME_SETTINGS or not os.path.isfile(RUNTIME_AI_KEYS_FILE):
        return {}
    try:
        with open(RUNTIME_AI_KEYS_FILE, "r", encoding="utf-8") as f:
            d = json.load(f)
            return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def active_ai_key(name):
    v = os.environ.get(name, "").strip()
    if v:
        return v
    return str(_load_runtime_ai_keys().get(name) or "").strip()


def _llm_configured():
    return bool(
        active_ai_key("GEMINI_API_KEY")
        or active_ai_key("OPENAI_API_KEY")
        or active_ai_key("GROQ_API_KEY")
    )


def _whisper_configured():
    return bool(
        _has_mod("faster_whisper")
        or _has_mod("whisper")
        or active_ai_key("GROQ_API_KEY")
        or active_ai_key("OPENAI_API_KEY")
    )


def _probe_video_size(path):
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg or not os.path.isfile(path):
        return 1920, 1080
    try:
        r = subprocess.run([ffmpeg, "-protocol_whitelist", "file", "-i", path], capture_output=True, text=True, timeout=8)
        for ln in (r.stderr or "").splitlines():
            if "Video:" in ln:
                m = re.search(r"\b(\d{2,5})x(\d{2,5})\b", ln)
                if m:
                    return int(m.group(1)), int(m.group(2))
    except Exception:
        pass
    return 1920, 1080


def _even(n):
    v = max(2, int(round(n)))
    return v - (v % 2)


def _clip_filter(vw, vh, ratio="9:16", fx=0.5):
    vw = max(2, int(vw or 1920))
    vh = max(2, int(vh or 1080))
    try:
        fx = min(0.95, max(0.05, float(fx)))
    except Exception:
        fx = 0.5
    if ratio == "1:1":
        side = _even(min(vw, vh))
        x = max(0, min(vw - side, int(round(fx * vw - side / 2))))
        y = max(0, (vh - side) // 2)
        out_side = 1080
        vf = f"crop={side}:{side}:{x}:{y}"
        if out_side != side:
            vf += f",scale={out_side}:{out_side}"
        return vf + ",setsar=1"
    if ratio == "16:9":
        return ("scale=1920:1080:force_original_aspect_ratio=decrease:force_divisible_by=2,"
                "pad=1920:1080:(ow-iw)/2:(oh-ih)/2,setsar=1")
    if vw / vh > 9.0 / 16.0:
        ch = vh - (vh % 2)
        cw = _even(ch * 9.0 / 16.0)
        if cw > vw:
            cw = vw - (vw % 2)
            ch = _even(cw * 16.0 / 9.0)
    else:
        cw = vw - (vw % 2)
        ch = _even(cw * 16.0 / 9.0)
        if ch > vh:
            ch = vh - (vh % 2)
            cw = _even(ch * 9.0 / 16.0)
    cw, ch = max(2, min(vw, cw)), max(2, min(vh, ch))
    x = max(0, min(vw - cw, int(round(fx * vw - cw / 2))))
    y = max(0, (vh - ch) // 2)
    vf = f"crop={cw}:{ch}:{x}:{y},scale=1080:1920:flags=lanczos"
    return vf + ",setsar=1"


def _ass_time(sec):
    sec = max(0.0, float(sec))
    cs = int(round(sec * 100.0))
    h, rem = divmod(cs, 360000)
    m, rem = divmod(rem, 6000)
    s, c = divmod(rem, 100)
    return f"{h}:{m:02d}:{s:02d}.{c:02d}"


def _wrap_ass_text(text, max_chars=26, upper=False):
    txt = re.sub(r"\s+", " ", str(text or "")).strip()
    if upper:
        txt = txt.upper()
    txt = txt.replace("\\", "/").replace("{", "(").replace("}", ")")
    words = txt.split(" ")
    lines, cur = [], ""
    for w in words:
        cand = f"{cur} {w}".strip()
        if cur and len(cand) > max_chars:
            lines.append(cur)
            cur = w
            if len(lines) >= 2:
                break
        else:
            cur = cand
    if cur and len(lines) < 3:
        lines.append(cur)
    return r"\N".join(lines[:3])


def _write_ass_subtitles(cues, start, end, out_ass_path, style="gold", pos="bottom", size="md"):
    dur = max(0.1, float(end) - float(start))
    fs = 52 if size == "sm" else 78 if size == "lg" else 64
    align = 8 if pos == "top" else 5 if pos == "middle" else 2
    mv = 0 if pos == "middle" else (180 if pos == "top" else 220)
    primary = "&H00FFFFFF" if style in ("clean", "boxed") else "&H007AD4F0"
    border_style = 1 if style in ("clean", "neon") else 3
    outline = 4 if style == "clean" else 8
    shadow = 3 if style in ("clean", "viral") else 0
    upper = style == "viral"
    header = (
        "[Script Info]\n"
        "ScriptType: v4.00+\n"
        "PlayResX: 1080\n"
        "PlayResY: 1920\n"
        "WrapStyle: 0\n\n"
        "[V4+ Styles]\n"
        "Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, "
        "Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, "
        "Alignment, MarginL, MarginR, MarginV, Encoding\n"
        f"Style: Default,DejaVu Sans,{fs},{primary},&H000000FF,&H00000000,&HC8000000,"
        f"-1,0,0,0,100,100,0,0,{border_style},{outline},{shadow},{align},60,60,{mv},1\n\n"
        "[Events]\n"
        "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n"
    )
    events = []
    for cue in cues or []:
        t0 = float(cue.get("t", 0)) - float(start)
        t1 = float(cue.get("end", cue.get("t", 0) + 3.0)) - float(start)
        cs = max(0.0, t0)
        ce = min(dur, max(cs + 0.3, t1))
        if ce <= 0.05 or cs >= dur:
            continue
        txt = _wrap_ass_text(cue.get("text", ""), max_chars=24 if size == "lg" else 28, upper=upper)
        if txt:
            events.append(f"Dialogue: 0,{_ass_time(cs)},{_ass_time(ce)},Default,,0,0,0,,{txt}\n")
    if not events:
        return False
    with open(out_ass_path, "w", encoding="utf-8") as af:
        af.write(header + "".join(events))
    return True


def _filter_cues_for_range(lines, start, end):
    out = []
    sorted_lines = sorted(
        [l for l in (lines or []) if isinstance(l, dict) and str(l.get("text") or "").strip()],
        key=lambda x: float(x.get("t", 0)),
    )
    for idx, l in enumerate(sorted_lines):
        t0 = float(l.get("t", 0))
        nxt = float(sorted_lines[idx + 1].get("t", 1e9)) if idx + 1 < len(sorted_lines) else 1e9
        t1 = min(nxt, float(l.get("end") or (t0 + 4.5)))
        if t1 > max(t0, start) and t0 < end:
            out.append({"t": t0, "end": t1, "text": str(l["text"]).strip()})
    return out


def trim_and_crop_clip(src_path, start, end, ratio="9:16", fx=0.5, crop_mode="", burn_cues=None, cap_style="gold", cap_pos="bottom", cap_size="md"):
    """ShortsFlow/ClippyMe Method 1 FFmpeg cut+crop using source-aware resolution."""
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg or not os.path.isfile(src_path):
        return None, "ffmpeg unavailable"
    dur = float(end) - float(start)
    if not 0 < dur <= MAX_CLIP_SECONDS:
        return None, "clip exceeds the duration limit"
    if ratio == "9:16" and crop_mode == "face" and abs(float(fx) - 0.5) < 0.02 and _has_mod("cv2"):
        step = dur / 4.0
        samples = [float(start) + step * i for i in range(1, 4)]
        detected = sorted(x for x in _opencv_face_focus_batch(src_path, samples) if x is not None)
        if detected:
            fx = detected[len(detected) // 2]
    cap_sig = ""
    if burn_cues:
        cap_sig = "|" + hashlib.sha256(json.dumps([cap_style, cap_pos, cap_size, burn_cues], sort_keys=True).encode()).hexdigest()[:12]
    ckey = hashlib.sha256(f"fullhd-v1|{src_path}|{start:.2f}|{end:.2f}|{ratio}|{fx:.3f}{cap_sig}".encode()).hexdigest()[:16]
    out_path = os.path.join(CACHE_DIR, f"{ckey}.mp4")
    if os.path.exists(out_path) and os.path.getsize(out_path) > 30_000:
        return out_path, None
    os.makedirs(CACHE_DIR, exist_ok=True)
    lock = _get_lock("clip:" + ckey)
    with lock:
        if os.path.exists(out_path) and os.path.getsize(out_path) > 30_000:
            return out_path, None
        vw, vh = _probe_video_size(src_path)
        vf = _clip_filter(vw, vh, ratio or "9:16", fx)
        pre_seek = max(0.0, float(start) - 1.5)
        fine_seek = max(0.0, float(start) - pre_seek)
        tmp = out_path + ".trim.tmp.mp4"
        with tempfile.TemporaryDirectory() as sub_dir:
            if burn_cues and _write_ass_subtitles(burn_cues, start, end, os.path.join(sub_dir, "sub.ass"), cap_style, cap_pos, cap_size):
                if vf.endswith(",setsar=1"):
                    vf = vf[:-9] + ",ass=sub.ass,setsar=1"
                else:
                    vf += ",ass=sub.ass"
            cmd = [
                ffmpeg, "-y", "-v", "error",
                "-ss", f"{pre_seek:.3f}", "-protocol_whitelist", "file", "-i", src_path,
                "-ss", f"{fine_seek:.3f}", "-t", f"{dur:.3f}",
                "-vf", vf,
                "-c:v", "libx264", "-threads", "2" if os.environ.get("RENDER") else "0", "-preset", "veryfast", "-crf", "19", "-pix_fmt", "yuv420p",
                "-c:a", "aac", "-b:a", "128k",
                "-fs", str(MAX_OUTPUT_BYTES), "-movflags", "+faststart",
                tmp,
            ]
            try:
                res = subprocess.run(cmd, cwd=sub_dir, capture_output=True, text=True, timeout=180)
                if res.returncode == 0 and os.path.exists(tmp) and 20_000 < os.path.getsize(tmp) < MAX_OUTPUT_BYTES:
                    os.replace(tmp, out_path)
                    prune_cache()
                    return out_path, None
                err = (res.stderr or "ffmpeg clip cut failed").strip()[:180]
            except Exception as exc:
                err = str(exc)[:180]
            finally:
                if os.path.exists(tmp):
                    try:
                        os.remove(tmp)
                    except OSError:
                        pass
        return None, err


def _analyze_audio_rms(src_path):
    """Extract 0.25s audio RMS loudness + speech/silence map via FFmpeg + stdlib array."""
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg or not os.path.isfile(src_path):
        return None
    cmd = [ffmpeg, "-v", "error", "-ss", "0", "-t", "1800", "-protocol_whitelist", "file", "-i", src_path, "-vn", "-ac", "1", "-ar", "8000", "-f", "s16le", "-"]
    try:
        res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=45)
        raw = res.stdout or b""
    except Exception:
        return None
    if len(raw) < 4000:
        return None
    samples = array.array("h")
    samples.frombytes(raw[: len(raw) - (len(raw) % 2)])
    hop = 2000  # 0.25s at 8000 Hz
    rms_list = []
    max_rms = 1.0
    for i in range(0, len(samples), hop):
        chunk = samples[i : i + hop]
        if not chunk:
            continue
        sq = sum(int(v) * int(v) for v in chunk[::4])
        cnt = max(1, len(chunk[::4]))
        val = math.sqrt(sq / cnt) / 32768.0
        rms_list.append(val)
        if val > max_rms:
            max_rms = val
    norm = max(0.01, max_rms)
    thr = max(0.008, max_rms * 0.09)
    rms_norm = [round(min(1.0, v / norm), 3) for v in rms_list]
    speech = [v > thr for v in rms_list]
    return {"rms": rms_norm, "speech": speech, "step": 0.25, "duration": round(len(rms_list) * 0.25, 2)}


def _parse_iso_duration(iso):
    m = re.fullmatch(r"PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?", str(iso or "").strip())
    if not m:
        return 0
    return int(m.group(1) or 0) * 3600 + int(m.group(2) or 0) * 60 + int(m.group(3) or 0)


def _parse_caption_payload(raw_txt):
    """Parse YouTube json3 or timedtext XML/srv3 payload into [{t, end, text}]."""
    raw = (raw_txt or "").lstrip()
    if not raw:
        return []
    lines = []
    if raw.startswith("{"):
        try:
            jd = json.loads(raw)
            for ev in jd.get("events") or []:
                segs = ev.get("segs") or []
                txt = re.sub(r"\s+", " ", "".join(str(s.get("utf8") or "") for s in segs)).strip()
                if not txt:
                    continue
                t0 = float(ev.get("tStartMs") or 0) / 1000.0
                d0 = float(ev.get("dDurationMs") or 3000) / 1000.0
                lines.append({"t": round(t0, 2), "end": round(t0 + max(0.5, d0), 2), "text": txt})
            return lines
        except Exception:
            return []
    try:
        root = ET.fromstring(raw)
        for el in root.findall(".//text"):
            txt = re.sub(r"\s+", " ", "".join(el.itertext())).strip()
            if txt:
                t0 = float(el.attrib.get("start") or 0)
                d0 = float(el.attrib.get("dur") or 3.0)
                lines.append({"t": round(t0, 2), "end": round(t0 + d0, 2), "text": txt})
        if not lines:
            for el in root.findall(".//p"):
                if "t" not in el.attrib:
                    continue
                txt = re.sub(r"\s+", " ", "".join(el.itertext())).strip()
                if txt:
                    t0 = float(el.attrib.get("t") or 0) / 1000.0
                    d0 = float(el.attrib.get("d") or 3000) / 1000.0
                    lines.append({"t": round(t0, 2), "end": round(t0 + d0, 2), "text": txt})
    except Exception:
        pass
    return lines


def _fetch_caption_url(opener, base_url, ua, cookie_hdr=""):
    if not base_url:
        return []
    hdrs = {"User-Agent": ua}
    if cookie_hdr:
        hdrs["Cookie"] = cookie_hdr
    urls = [base_url]
    if "fmt=" not in base_url:
        urls.append(base_url + ("&" if "?" in base_url else "?") + "fmt=json3")
    for u in urls:
        try:
            raw = _http_open(opener, Request(u, headers=hdrs), timeout=8).read(2_000_000).decode("utf-8", "ignore")
            lines = _parse_caption_payload(raw)
            if lines:
                return lines
        except Exception:
            continue
    return []


def _pick_caption_track(tracks, lang="en"):
    if not tracks:
        return None
    for t in tracks:
        if (t.get("languageCode") or "").lower() == lang.lower():
            return t
    for t in tracks:
        if (t.get("languageCode") or "").lower().startswith(lang.lower()):
            return t
    return tracks[0]


def _ytdlp_caption_lines(opener, d, lang="en", orig_lang="", cookie_hdr=""):
    for bucket_name in ("subtitles", "automatic_captions"):
        bucket = d.get(bucket_name) or {}
        if not isinstance(bucket, dict) or not bucket:
            continue
        candidates = [lang, f"{lang}-orig", orig_lang, f"{orig_lang}-orig", "en"]
        for k in bucket.keys():
            if k.endswith("-orig"):
                candidates.append(k)
        candidates.extend(bucket.keys())
        seen = set()
        for code in candidates:
            if not code or code in seen or code not in bucket:
                continue
            seen.add(code)
            entries = bucket.get(code) or []
            entries_sorted = sorted(
                [e for e in entries if isinstance(e, dict) and e.get("url")],
                key=lambda e: 0 if e.get("ext") == "json3" else 1 if e.get("ext") in ("srv1", "srv2", "srv3") else 2,
            )
            for ent in entries_sorted[:2]:
                lines = _fetch_caption_url(opener, ent["url"], BROWSER_UA, cookie_hdr)
                if lines:
                    return lines
    return []


_YT_META_CACHE = {}
_YT_META_LOCK = threading.Lock()
_YT_META_TTL = 300


def _meta_cache_get(key):
    with _YT_META_LOCK:
        entry = _YT_META_CACHE.get(key)
        if entry and time.monotonic() - entry[0] < _YT_META_TTL:
            return entry[1]
        _YT_META_CACHE.pop(key, None)
    return None


def _meta_cache_set(key, val):
    with _YT_META_LOCK:
        if len(_YT_META_CACHE) >= 64:
            oldest = next(iter(_YT_META_CACHE))
            _YT_META_CACHE.pop(oldest, None)
        _YT_META_CACHE[key] = (time.monotonic(), val)


def _fetch_yt_next_heatmap(yt_id, opener=None, cookie_hdr=""):
    """Fetch public Most Replayed heatmap + basic metadata via youtubei/v1/next."""
    if not yt_id:
        return None
    body = {
        "videoId": yt_id,
        "context": {"client": {"clientName": "WEB", "clientVersion": "2.20260508.01.0", "hl": "en"}},
    }
    hdrs = {
        "Content-Type": "application/json",
        "User-Agent": BROWSER_UA,
        "Origin": "https://www.youtube.com",
        "Referer": f"https://www.youtube.com/watch?v={yt_id}",
        "Cookie": cookie_hdr or _IT_CONSENT_COOKIE,
    }
    req = Request("https://www.youtube.com/youtubei/v1/next?prettyPrint=false", data=json.dumps(body).encode(), headers=hdrs)
    try:
        resp = opener.open(req, timeout=8) if opener is not None else urlopen(req, timeout=8)
        raw = resp.read(4_000_000).decode("utf-8", "ignore")
    except Exception:
        return None
    markers = re.findall(r'"startMillis":"(\d+)","durationMillis":"(\d+)","intensityScoreNormalized":([0-9.eE+-]+)', raw)
    heatmap = [
        {"start_time": int(s) / 1000.0, "end_time": (int(s) + int(d)) / 1000.0, "value": float(v)}
        for s, d, v in markers
    ]
    if not heatmap:
        return None
    dur = int(round(heatmap[-1]["end_time"]))
    dm = re.search(r'"approxDurationMs":"(\d+)"', raw)
    if dm:
        dur = max(dur, int(int(dm.group(1)) / 1000))
    tm = re.search(r'"videoPrimaryInfoRenderer":\{"title":\{"runs":\[\{"text":"((?:[^"\\]|\\.)*)"', raw)
    title = ""
    if tm:
        try:
            title = json.loads('"' + tm.group(1) + '"')
        except Exception:
            title = tm.group(1)
    am = re.search(r'"videoOwnerRenderer":\{.*?"title":\{"runs":\[\{"text":"((?:[^"\\]|\\.)*)"', raw)
    uploader = ""
    if am:
        try:
            uploader = json.loads('"' + am.group(1) + '"')
        except Exception:
            uploader = am.group(1)
    return {
        "id": yt_id,
        "duration": dur,
        "lengthSeconds": dur,
        "title": title,
        "uploader": uploader,
        "thumbnail": f"https://i.ytimg.com/vi/{yt_id}/maxresdefault.jpg",
        "heatmap": heatmap,
    }


def _yt_data_api_info(yt_id):
    """Fetch duration/title/uploader/views from YouTube Data API v3 when YOUTUBE_API_KEY is configured."""
    if not yt_id or not YOUTUBE_API_KEY or not _charge_youtube_request("videos"):
        return None
    target = f"https://www.googleapis.com/youtube/v3/videos?{urlencode([('part', 'snippet,contentDetails,statistics'), ('id', yt_id), ('key', YOUTUBE_API_KEY)])}"
    try:
        with urlopen(Request(target, headers={"Referer": YOUTUBE_REFERER, "Accept": "application/json"}), timeout=8) as resp:
            items = (json.loads(resp.read(500_000).decode("utf-8", "ignore")).get("items") or [])
        if not items:
            return None
        it = items[0]
        sn = it.get("snippet") or {}
        dur = _parse_iso_duration((it.get("contentDetails") or {}).get("duration"))
        if dur <= 0:
            return None
        return {
            "id": yt_id,
            "title": sn.get("title") or "",
            "duration": dur,
            "lengthSeconds": dur,
            "thumbnail": f"https://i.ytimg.com/vi/{yt_id}/maxresdefault.jpg",
            "uploader": sn.get("channelTitle") or "",
            "view_count": int((it.get("statistics") or {}).get("viewCount") or 0),
            "language": sn.get("defaultAudioLanguage") or sn.get("defaultLanguage") or "",
        }
    except Exception:
        return None


def _yt_watch_info_and_captions(opener, yt_id, lang="en", cookie_hdr=""):
    """Extract videoDetails + captionTracks directly from the YouTube watch page."""
    hdrs = {
        "User-Agent": BROWSER_UA,
        "Accept-Language": "en-US,en;q=0.9",
        "Cookie": cookie_hdr or _IT_CONSENT_COOKIE,
    }
    try:
        html = _http_open(opener, Request(f"https://www.youtube.com/watch?v={yt_id}", headers=hdrs), timeout=10).read(3_000_000).decode("utf-8", "ignore")
    except Exception:
        return None, []
    m = re.search(r"ytInitialPlayerResponse\s*=\s*\{", html)
    if not m:
        return None, []
    try:
        data, _ = json.JSONDecoder().raw_decode(html, m.end() - 1)
    except Exception:
        return None, []
    vd = data.get("videoDetails") or {}
    if not vd.get("lengthSeconds"):
        return None, []
    dur = int(float(vd.get("lengthSeconds") or 0))
    info = {
        "id": yt_id,
        "title": vd.get("title") or "",
        "duration": dur,
        "lengthSeconds": dur,
        "thumbnail": f"https://i.ytimg.com/vi/{yt_id}/maxresdefault.jpg",
        "uploader": vd.get("author") or "",
        "view_count": int(float(vd.get("viewCount") or 0)),
    }
    tracks = ((data.get("captions") or {}).get("playerCaptionsTracklistRenderer") or {}).get("captionTracks") or []
    pick = _pick_caption_track(tracks, lang)
    if pick:
        info["language"] = pick.get("languageCode") or ""
    lines = _fetch_caption_url(opener, pick.get("baseUrl") if pick else "", BROWSER_UA, cookie_hdr)
    return info, lines


def _replay_info(yt_id):
    """Fetch the public replay curve + info/captions fast in parallel before yt-dlp fallback."""
    cached = _meta_cache_get(("replay", yt_id))
    if cached is not None:
        return cached
    px = active_proxy_url()
    ck = active_cookies_file()
    cookie_hdr = _netscape_cookie_header(ck) if ck else ""
    next_box = [None]
    info_box = [(None, [])]
    def run_next():
        next_box[0] = _fetch_yt_next_heatmap(yt_id, _it_opener(px) if px else None, cookie_hdr)
    def run_info():
        info_box[0] = _fetch_yt_info_and_captions(yt_id)
    t1 = threading.Thread(target=run_next, daemon=True)
    t2 = threading.Thread(target=run_info, daemon=True)
    t1.start()
    t2.start()
    t1.join(timeout=9)
    t2.join(timeout=max(0.5, 9))
    next_info = next_box[0]
    info_val, lines_val = info_box[0]
    if next_info and next_info.get("heatmap"):
        if info_val:
            for k in ("duration", "lengthSeconds", "title", "uploader", "view_count", "language"):
                if info_val.get(k):
                    next_info[k] = info_val[k]
        else:
            api_info = _yt_data_api_info(yt_id)
            if api_info:
                for k in ("duration", "lengthSeconds", "title", "uploader", "view_count", "language"):
                    if api_info.get(k):
                        next_info[k] = api_info[k]
        if lines_val:
            next_info["lines"] = lines_val
        _meta_cache_set(("replay", yt_id), next_info)
        return next_info
    ensure_pot_server()
    cmd = ["yt-dlp", "--ignore-config", "--no-warnings", "--no-playlist",
           "--skip-download", "--ignore-no-formats-error", "--dump-single-json"]
    if shutil.which("node"):
        cmd.extend(["--js-runtimes", "node"])
    if px:
        cmd.extend(["--proxy", px])
    try:
        with tempfile.TemporaryDirectory() as work:
            run_cmd = list(cmd)
            if ck:
                jar = os.path.join(work, "cookies.txt")
                shutil.copyfile(ck, jar)
                run_cmd.extend(["--cookies", jar])
            res = subprocess.run(run_cmd + ["--", "https://www.youtube.com/watch?v=" + yt_id],
                                 capture_output=True, timeout=12, check=True)
        data = json.loads(res.stdout)
        if data.get("duration") and data.get("heatmap"):
            result = {k: data.get(k) for k in ("id", "duration", "title", "uploader",
                                               "view_count", "thumbnail", "heatmap")}
            result["language"] = data.get("language") or next(
                (key[:-5] for key in (data.get("automatic_captions") or {}) if key.endswith("-orig")), "")
            result["lengthSeconds"] = data["duration"]
            result["sourceHeight"] = max((f.get("height") or 0 for f in data.get("formats") or []
                                          if f.get("vcodec") != "none"), default=0)
            if lines_val:
                result["lines"] = lines_val
            _meta_cache_set(("replay", yt_id), result)
            return result
    except (OSError, ValueError, subprocess.SubprocessError):
        pass
    opener = _it_opener(px)
    next_info2 = _fetch_yt_next_heatmap(yt_id, opener, cookie_hdr)
    if next_info2:
        api_info = info_val or _yt_data_api_info(yt_id)
        if api_info:
            for k in ("duration", "lengthSeconds", "title", "uploader", "view_count", "language"):
                if api_info.get(k):
                    next_info2[k] = api_info[k]
        if lines_val:
            next_info2["lines"] = lines_val
        _meta_cache_set(("replay", yt_id), next_info2)
        return next_info2
    return None


def _fetch_yt_info_and_captions(yt_id, lang="en"):
    """Fetch YouTube metadata + timedtext captions via InnerTube, watch page, yt-dlp, or API."""
    if not yt_id:
        return None, []
    cached = _meta_cache_get(("info", yt_id, lang))
    if cached is not None:
        return cached
    def _ret(inf, lns):
        if inf and lns:
            _meta_cache_set(("info", yt_id, lang), (inf, lns))
            if inf.get("language"):
                _meta_cache_set(("info", yt_id, inf["language"]), (inf, lns))
        return inf, lns
    proxy_url = active_proxy_url()
    ck = active_cookies_file()
    cookie_hdr = _netscape_cookie_header(ck) if ck else ""
    openers = [_it_opener(proxy_url)]
    if not proxy_url and (warp_alive() or ensure_warp_proxy()):
        openers.append(_it_opener(f"http://127.0.0.1:{WARP_HTTP_PORT}"))
    best_info = None
    for opener in openers:
        visitor = _it_visitor_data(opener)
        for cl in _IT_CLIENTS:
            is_web = bool(cl.get("isWeb"))
            if is_web and not cookie_hdr:
                continue
            body = {
                "videoId": yt_id, "params": "2AMB",
                "context": {"client": {"clientName": cl["clientName"], "clientVersion": cl["clientVersion"], "userAgent": cl["userAgent"], "hl": "en", **({"visitorData": visitor} if visitor else {})}},
                "racyCheckOk": True, "contentCheckOk": True,
            }
            hdrs = {
                "Content-Type": "application/json", "User-Agent": cl["userAgent"],
                "X-YouTube-Client-Name": cl["clientId"], "X-YouTube-Client-Version": cl["clientVersion"],
                "Cookie": cookie_hdr if (is_web and cookie_hdr) else _IT_CONSENT_COOKIE,
            }
            if visitor:
                hdrs["X-Goog-Visitor-Id"] = visitor
            if is_web and cookie_hdr:
                sh = _sapisid_hash(cookie_hdr)
                if sh:
                    hdrs["Authorization"] = sh
                    hdrs["Origin"] = "https://www.youtube.com"
                    hdrs["X-Origin"] = "https://www.youtube.com"
                    hdrs["X-Goog-AuthUser"] = "0"
            try:
                api_url = f"https://www.youtube.com/youtubei/v1/player?key={cl['apiKey']}&prettyPrint=false"
                data = json.loads(_http_open(opener, Request(api_url, data=json.dumps(body).encode(), headers=hdrs), timeout=8).read().decode("utf-8", "ignore"))
            except Exception:
                continue
            vd = data.get("videoDetails") or {}
            if not vd.get("lengthSeconds"):
                continue
            info = {
                "id": yt_id,
                "title": vd.get("title") or "",
                "duration": int(float(vd.get("lengthSeconds") or 0)),
                "lengthSeconds": int(float(vd.get("lengthSeconds") or 0)),
                "thumbnail": f"https://i.ytimg.com/vi/{yt_id}/maxresdefault.jpg",
                "uploader": vd.get("author") or "",
                "view_count": int(float(vd.get("viewCount") or 0)),
            }
            tracks = ((data.get("captions") or {}).get("playerCaptionsTracklistRenderer") or {}).get("captionTracks") or []
            pick = _pick_caption_track(tracks, lang)
            if pick:
                info["language"] = pick.get("languageCode") or ""
            lines = _fetch_caption_url(opener, pick.get("baseUrl") if pick else "", cl["userAgent"], cookie_hdr if is_web else "")
            if lines:
                return _ret(info, lines)
            best_info = best_info or info
    w_info, w_lines = _yt_watch_info_and_captions(openers[0], yt_id, lang, cookie_hdr)
    if w_info:
        best_info = best_info or w_info
        if w_lines:
            return _ret(w_info, w_lines)
    # Fallback: yt-dlp with cookies + PO-token provider (+ --ignore-no-formats-error so metadata & captions survive format blocks)
    try:
        ensure_pot_server()
        cmd = ["yt-dlp", "-4", "--ignore-config", "--no-playlist", "--no-warnings",
               "--skip-download", "--ignore-no-formats-error", "--socket-timeout", "10", "--dump-single-json"]
        if shutil.which("node"):
            cmd += ["--js-runtimes", "node"]
        if proxy_url:
            cmd += ["--proxy", proxy_url]
        with tempfile.TemporaryDirectory() as work:
            if ck:
                jar = os.path.join(work, "cookies.txt")
                shutil.copyfile(ck, jar)
                cmd += ["--cookies", jar]
            cmd += ["--", f"https://www.youtube.com/watch?v={yt_id}"]
            run = subprocess.run(cmd, capture_output=True, text=True, timeout=14)
        if run.stdout and run.stdout.strip().startswith("{"):
            d = json.loads(run.stdout)
            if d.get("duration"):
                orig_lang = d.get("language") or next(
                    (k[:-5] for k in (d.get("automatic_captions") or {}) if k.endswith("-orig")), "")
                y_info = {
                    "id": yt_id,
                    "title": d.get("title") or "",
                    "duration": int(d["duration"]),
                    "lengthSeconds": int(d["duration"]),
                    "thumbnail": f"https://i.ytimg.com/vi/{yt_id}/maxresdefault.jpg",
                    "uploader": d.get("uploader") or "",
                    "view_count": int(d.get("view_count") or 0),
                    "language": orig_lang,
                }
                if d.get("heatmap"):
                    y_info["heatmap"] = d["heatmap"]
                y_lines = _ytdlp_caption_lines(openers[0], d, lang, orig_lang, cookie_hdr)
                if y_lines or y_info.get("heatmap"):
                    return _ret(y_info, y_lines)
                best_info = best_info or y_info
        else:
            print("info yt-dlp fallback failed:", (run.stderr or "")[-300:], flush=True)
    except Exception as exc:
        print("info yt-dlp fallback error:", exc, flush=True)
    if not best_info:
        best_info = _yt_data_api_info(yt_id)
    if best_info and not best_info.get("heatmap"):
        next_info = _fetch_yt_next_heatmap(yt_id, openers[0], cookie_hdr)
        if next_info and next_info.get("heatmap"):
            best_info["heatmap"] = next_info["heatmap"]
    return best_info, []


_SF_VIRAL_WORDS = ("no way", "wait", "what", "crazy", "insane", "oh my god", "unbelievable", "shocking", "finally", "secret", "never", "mistake", "truth", "actually", "stop")


def method1_score_segment(text):
    """ShortsFlow engine/analysis.py score_segment heuristic."""
    score = 0.0
    t_low = (text or "").lower()
    score += min(3, (text or "").count("!")) * 8
    score += min(3, sum(1 for w in (text or "").split() if w.isupper() and len(w) > 3)) * 5
    for kw in _SF_VIRAL_WORDS:
        if re.search(rf"\b{re.escape(kw)}\b", t_low):
            score += 12
    score += min(3, len(re.findall(r"\d[\d,.]*%?", text or ""))) * 6
    score += min(3, (text or "").count("?")) * 5
    return score


_WHISPER_LOCK = threading.Lock()
_WHISPER_CACHE = {}
_CV2_CASCADE_LOCK = threading.Lock()
_CV2_CASCADE = None


def _transcribe_with_whisper_if_available(src_path):
    """Use faster-whisper / openai-whisper / Groq/OpenAI Whisper API when configured."""
    if _has_mod("faster_whisper"):
        try:
            from faster_whisper import WhisperModel
            mname = os.environ.get("WHISPER_MODEL", "base")
            with _WHISPER_LOCK:
                m = _WHISPER_CACHE.get(("fw", mname))
                if m is None:
                    m = WhisperModel(mname, device="cpu", compute_type="int8")
                    _WHISPER_CACHE[("fw", mname)] = m
                segs, _ = m.transcribe(src_path, word_timestamps=False)
                return [{"t": round(s.start, 2), "end": round(s.end, 2), "text": s.text.strip()} for s in segs if s.text.strip()], "faster-whisper"
        except Exception:
            pass
    if _has_mod("whisper"):
        try:
            import whisper
            mname = os.environ.get("WHISPER_MODEL", "base")
            with _WHISPER_LOCK:
                m = _WHISPER_CACHE.get(("ow", mname))
                if m is None:
                    m = whisper.load_model(mname)
                    _WHISPER_CACHE[("ow", mname)] = m
                res = m.transcribe(src_path)
            return [{"t": round(float(s["start"]), 2), "end": round(float(s["end"]), 2), "text": s["text"].strip()} for s in (res.get("segments") or []) if s.get("text", "").strip()], "whisper"
        except Exception:
            pass
    grq = active_ai_key("GROQ_API_KEY")
    oai = active_ai_key("OPENAI_API_KEY")
    ffmpeg = shutil.which("ffmpeg")
    if (grq or oai) and ffmpeg and os.path.isfile(src_path):
        try:
            with tempfile.TemporaryDirectory() as tmpd:
                mp3 = os.path.join(tmpd, "audio.mp3")
                subprocess.run([ffmpeg, "-y", "-v", "error", "-t", "1800", "-protocol_whitelist", "file", "-i", src_path, "-vn", "-ac", "1", "-ar", "16000", "-b:a", "32k", mp3], capture_output=True, timeout=60)
                if os.path.isfile(mp3) and os.path.getsize(mp3) < 24 * 1024 * 1024:
                    with open(mp3, "rb") as mf:
                        audio_bytes = mf.read()
                    key = grq or oai
                    api = "https://api.groq.com/openai/v1/audio/transcriptions" if grq else "https://api.openai.com/v1/audio/transcriptions"
                    mdl = "whisper-large-v3-turbo" if grq else "whisper-1"
                    bnd = "----ClipsMeWhisper" + hashlib.md5(audio_bytes[:64]).hexdigest()[:12]
                    parts = [
                        f"--{bnd}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\n{mdl}\r\n".encode(),
                        f"--{bnd}\r\nContent-Disposition: form-data; name=\"response_format\"\r\n\r\nverbose_json\r\n".encode(),
                        f"--{bnd}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"audio.mp3\"\r\nContent-Type: audio/mpeg\r\n\r\n".encode(),
                        audio_bytes,
                        f"\r\n--{bnd}--\r\n".encode(),
                    ]
                    req = Request(api, data=b"".join(parts), headers={"Authorization": f"Bearer {key}", "Content-Type": f"multipart/form-data; boundary={bnd}"})
                    res = json.loads(urlopen(req, timeout=60).read(5_000_000).decode("utf-8", "ignore"))
                    segs = [{"t": round(float(s["start"]), 2), "end": round(float(s["end"]), 2), "text": str(s["text"]).strip()} for s in (res.get("segments") or []) if str(s.get("text") or "").strip()]
                    if segs:
                        return segs, "groq-whisper" if grq else "openai-whisper"
        except Exception:
            pass
    return [], "none"


def _get_cv2_cascade():
    global _CV2_CASCADE
    with _CV2_CASCADE_LOCK:
        if _CV2_CASCADE is None:
            import cv2
            _CV2_CASCADE = cv2.CascadeClassifier(os.path.join(cv2.data.haarcascades, "haarcascade_frontalface_default.xml"))
        return _CV2_CASCADE


def _opencv_face_focus_batch(src_path, times):
    """OpenCV Haar face X focus (0..1) across multiple timestamps using one VideoCapture."""
    out = [None] * len(times)
    if not times or not _has_mod("cv2"):
        return out
    cap = None
    try:
        import cv2
        cap = cv2.VideoCapture(src_path)
        if not cap.isOpened():
            return out
        cas = _get_cv2_cascade()
        for idx, t_sec in enumerate(times):
            cap.set(cv2.CAP_PROP_POS_MSEC, float(t_sec) * 1000.0)
            ok, frame = cap.read()
            if not ok or frame is None:
                continue
            _, w = frame.shape[:2]
            gray = cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
            with _CV2_CASCADE_LOCK:
                boxes = cas.detectMultiScale(gray, 1.1, 5, minSize=(24, 24))
            if len(boxes):
                bx, _, bw, _ = max(boxes, key=lambda b: b[2] * b[3])
                out[idx] = round(min(0.92, max(0.08, (bx + bw / 2.0) / max(1, w))), 3)
    except Exception:
        pass
    finally:
        if cap is not None:
            try:
                cap.release()
            except Exception:
                pass
    return out


def _opencv_face_focus(src_path, t_sec):
    """OpenCV Haar face X focus (0..1) if cv2 is installed, else None."""
    return _opencv_face_focus_batch(src_path, [t_sec])[0]


def _llm_pick_highlights(segments, count=10, min_len=60, max_len=72):
    """Optional Gemini / OpenAI / Groq LLM highlight selector when API key is configured."""
    if not segments:
        return []
    listing = "\n".join(f"[{s['t']:.1f}-{s.get('end', s['t']+3):.1f}] {s['text']}" for s in segments[:220])
    prompt = (
        f"Pick up to {count} viral short clips ({min_len}-{max_len}s each) from this timestamped transcript. "
        "Return ONLY valid JSON list: [{\"start\": <sec>, \"end\": <sec>, \"hook\": \"<short title>\", \"score\": <50-99>}].\n"
        + listing
    )
    gem = active_ai_key("GEMINI_API_KEY")
    oai = active_ai_key("OPENAI_API_KEY")
    grq = active_ai_key("GROQ_API_KEY")
    try:
        raw_txt = ""
        if gem:
            req = Request(
                f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.0-flash:generateContent?key={gem}",
                data=json.dumps({"contents": [{"parts": [{"text": prompt}]}]}).encode(),
                headers={"Content-Type": "application/json"},
            )
            d = json.loads(urlopen(req, timeout=20).read().decode("utf-8", "ignore"))
            raw_txt = (((d.get("candidates") or [{}])[0].get("content") or {}).get("parts") or [{}])[0].get("text", "")
        elif grq or oai:
            key = grq or oai
            api = "https://api.groq.com/openai/v1/chat/completions" if grq else "https://api.openai.com/v1/chat/completions"
            mdl = "llama-3.3-70b-versatile" if grq else "gpt-4o-mini"
            req = Request(
                api,
                data=json.dumps({"model": mdl, "messages": [{"role": "user", "content": prompt}], "temperature": 0.3}).encode(),
                headers={"Content-Type": "application/json", "Authorization": f"Bearer {key}"},
            )
            d = json.loads(urlopen(req, timeout=20).read().decode("utf-8", "ignore"))
            raw_txt = ((d.get("choices") or [{}])[0].get("message") or {}).get("content", "")
        m = re.search(r"\[.*\]", raw_txt, re.S)
        if m:
            arr = json.loads(m.group(0))
            return [x for x in arr if isinstance(x, dict) and float(x.get("end", 0)) > float(x.get("start", 0))]
    except Exception:
        pass
    return []


def method1_analyze(url="", file_name="", min_len=60.0, max_len=72.0, count=10, lang="en"):
    """Full ShortsFlow Method 1 pipeline: transcript + RMS silence snap + heuristic/LLM + face focus."""
    src_path = ""
    info = {}
    segments = []
    whisper_used = "none"
    if file_name and re.fullmatch(r"[0-9a-f]{16}\.mp4", file_name):
        cand = os.path.join(CACHE_DIR, file_name)
        if os.path.isfile(cand):
            src_path = cand
    elif url:
        yt_id = _extract_yt_id(url)
        if yt_id:
            info, segments = _fetch_yt_info_and_captions(yt_id, lang)
        # Reuse cached video if already downloaded; only trigger download when no duration/info was resolved.
        for q_try in ("1080", "720", "360"):
            ck = os.path.join(CACHE_DIR, f"{video_key(url + '|' + q_try)}.mp4")
            if os.path.isfile(ck) and os.path.getsize(ck) > 100_000:
                src_path = ck
                break
        if not src_path and not (info and info.get("duration")):
            p, _ = fetch(url, "360")
            if p and os.path.isfile(p):
                src_path = p
    if src_path and not segments:
        segments, whisper_used = _transcribe_with_whisper_if_available(src_path)
    rms_data = _analyze_audio_rms(src_path) if src_path else None
    dur = float((info or {}).get("duration") or (rms_data or {}).get("duration") or (segments[-1]["end"] if segments else 0))
    if dur < 5:
        return None, "could not measure video duration"
    min_len = max(60.0, min_len)
    max_len = max(min_len, max_len)
    if dur < 60:
        return None, "Choose a video at least one minute long"
    min_len = min(min_len, dur)
    llm_picks = _llm_pick_highlights(segments, count=count, min_len=min_len, max_len=max_len) if segments else []
    clips = []
    if llm_picks:
        for idx, p in enumerate(llm_picks[:count]):
            s, e = max(0.0, float(p["start"])), min(dur, float(p["end"]))
            if min_len <= e - s <= max_len and not any(s < c["end"] and e > c["start"] for c in clips):
                clips.append({"n": idx + 1, "start": round(s, 2), "end": round(e, 2), "score": min(99, max(50, int(p.get("score", 80)))), "hook": str(p.get("hook") or "")[:90], "sourceMethod": "llm+transcript"})
    if not clips:
        n_win = max(count, min(40, int(round(dur / max(10.0, (min_len + max_len) / 2.0)))))
        seg_w = dur / max(1, n_win)
        sp = (rms_data or {}).get("speech") or []
        rm = (rms_data or {}).get("rms") or []
        scored = []
        min_clip_dur = min_len
        for i in range(n_win):
            s = i * seg_w
            e = min(dur, s + min(max_len, max(min_len, seg_w)))
            if e - s < min_clip_dur:
                continue
            txt = " ".join(x["text"] for x in segments if s - 1 <= x["t"] < e)
            h_sc = method1_score_segment(txt)
            r_sc = 0.0
            if sp:
                lo_i, hi_i = max(0, int(s / 0.25)), min(len(sp), int(e / 0.25))
                if hi_i > lo_i:
                    sp_r = sum(1 for v in sp[lo_i:hi_i] if v) / (hi_i - lo_i)
                    en_r = sum(rm[lo_i:hi_i]) / (hi_i - lo_i)
                    r_sc = sp_r * 25.0 + en_r * 20.0
            # Silence boundary snap (0.9s-2.5s pauses)
            if sp:
                for idx_s in range(max(1, int((s - 2.0) / 0.25)), min(len(sp) - 1, int((s + 2.0) / 0.25))):
                    if not sp[idx_s - 1] and sp[idx_s]:
                        s = round(idx_s * 0.25, 2)
                        break
                for idx_e in range(max(1, int((e - 2.0) / 0.25)), min(len(sp) - 1, int((e + 2.0) / 0.25))):
                    if sp[idx_e - 1] and not sp[idx_e]:
                        cand_e = round(idx_e * 0.25, 2)
                        if cand_e - s >= min_clip_dur:
                            e = cand_e
                        break
            if e - s < min_clip_dur or e > dur:
                continue
            if not txt.strip() and not r_sc:
                continue
            total_sc = int(min(99, max(45, round(46 + h_sc + r_sc))))
            scored.append({"start": round(s, 2), "end": round(e, 2), "score": total_sc, "hook": txt[:72], "sourceMethod": "heuristic+rms+snap"})
        scored.sort(key=lambda x: x["score"], reverse=True)
        picked = []
        for c in scored:
            if any(c["start"] < p["end"] and c["end"] > p["start"] for p in picked):
                continue
            picked.append(c)
            if len(picked) >= count:
                break
        for idx, c in enumerate(picked):
            c["n"] = idx + 1
            clips.append(c)
    if src_path and _has_mod("cv2") and clips:
        fxs = _opencv_face_focus_batch(src_path, [(c["start"] + c["end"]) / 2.0 for c in clips])
        for c, fx in zip(clips, fxs):
            if fx is not None:
                c["focusX"] = fx
    return {
        "ok": True,
        "duration": round(dur, 2),
        "info": info,
        "transcript": segments,
        "rms": rms_data,
        "clips": clips,
        "engine": {
            "ffmpeg": bool(shutil.which("ffmpeg")),
            "whisper": whisper_used,
            "captions": bool(segments) and whisper_used == "none",
            "opencv": _has_mod("cv2"),
            "llm": bool(llm_picks),
        },
    }, None


def _safe_content_length(headers, max_bytes):
    raw = str(headers.get("Content-Length") or "0").strip()
    if not raw.isdigit():
        return None
    val = int(raw)
    if val <= 0 or val > max_bytes:
        return None
    return val


def _safe_float(val, default, lo=None, hi=None):
    try:
        num = float(val)
        if not math.isfinite(num):
            return default
    except (TypeError, ValueError):
        return default
    if lo is not None:
        num = max(lo, num)
    if hi is not None:
        num = min(hi, num)
    return num


def _safe_int(val, default, lo=None, hi=None):
    try:
        num = int(val)
    except (TypeError, ValueError):
        return default
    if lo is not None:
        num = max(lo, num)
    if hi is not None:
        num = min(hi, num)
    return num


def _authorize_admin(headers):
    """Gate mutating admin routes (/cookies, /proxy, /ai-keys) against unauthenticated third-party callers."""
    owner_tok = os.environ.get("CLIPSME_OWNER_TOKEN", "").strip()
    origin = str(headers.get("Origin") or "").strip()
    if origin and origin not in ADMIN_ORIGINS:
        return False, "forbidden origin"
    if owner_tok:
        sent = str(headers.get("X-ClipsMe-Owner-Token") or "").strip()
        if not sent:
            auth = str(headers.get("Authorization") or "").strip()
            if auth.lower().startswith("bearer "):
                sent = auth[7:].strip()
        if not sent or not hmac.compare_digest(sent.encode(), owner_tok.encode()):
            return False, "owner token required"
        return True, ""
    return False, "Server settings are read-only until CLIPSME_OWNER_TOKEN is configured."


def _valid_range(start, end):
    return all(re.fullmatch(r"\d+(?:\.\d+)?", x) and math.isfinite(float(x))
               for x in (start, end)) and 0 < float(end) - float(start) <= MAX_CLIP_SECONDS


def _file_signature(name, expires, trimmed, burned="0"):
    payload = f"{name}:{expires}:{trimmed}" + (f":{burned}" if burned == "1" else "")
    return hmac.new(FILE_SIGNING_KEY, payload.encode(), hashlib.sha256).hexdigest()


def _file_redirect(name, trimmed, burned="0"):
    expires = str(int(time.time()) + FILE_LINK_TTL_SECONDS)
    params = {"expires": expires, "trimmed": trimmed, "signature": _file_signature(name, expires, trimmed, burned)}
    if burned == "1":
        params["burned"] = "1"
    return f"/file/{quote(name)}?{urlencode(params)}"


def _file_authorized(name, query):
    expires = (query.get("expires") or [""])[0]
    trimmed = (query.get("trimmed") or ["0"])[0]
    burned = (query.get("burned") or ["0"])[0]
    signature = (query.get("signature") or [""])[0]
    if not re.fullmatch(r"[0-9]{1,12}", expires) or trimmed not in ("0", "1") or burned not in ("0", "1") or not re.fullmatch(r"[0-9a-f]{64}", signature):
        return False
    now = int(time.time())
    return now < int(expires) <= now + FILE_LINK_TTL_SECONDS and hmac.compare_digest(
        signature, _file_signature(name, expires, trimmed, burned)
    )


class Handler(BaseHTTPRequestHandler):
    def _request_url(self):
        parsed = urlparse(self.path)
        if parsed.path.startswith("/v1/"):
            return parsed._replace(path=parsed.path[3:])
        return parsed

    def log_request(self, code="-", size="-"):
        path = self._request_url().path
        route = path if path in {"/health", "/readiness", "/yt-api", "/upload", "/clip", "/info", "/captions", "/download", "/analyze", "/cookies", "/proxy", "/ai-keys"} else "[file or other]"
        method = self.command if self.command in {"GET", "POST", "DELETE", "OPTIONS", "HEAD"} else "[other]"
        self.log_message("%s %s %s", method, route, code)

    def log_error(self, _format, *args):
        self.log_message("HTTP request rejected")

    def end_headers(self):
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        super().end_headers()

    def _rate_allowed(self):
        if _accept_public_request(self.client_address[0]):
            return True
        self._json(429, {"error": "rate limit exceeded"})
        return False

    def _cors_origin(self):
        path = self._request_url().path
        if path in ("/cookies", "/proxy", "/ai-keys"):
            origin = str(self.headers.get("Origin") or "").strip()
            return origin if origin in ADMIN_ORIGINS else "https://ahmedfarazrajpoot.github.io"
        return "*"

    def _json(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Access-Control-Allow-Origin", self._cors_origin())
        self.send_header("Vary", "Origin")
        self.send_header("Access-Control-Expose-Headers", "Content-Disposition, X-ClipsMe-Trimmed, X-ClipsMe-Captions-Burned")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def do_HEAD(self):
        path = self._request_url().path
        if path in ("/health", "/readiness") or path.startswith("/file/"):
            return self.do_GET()
        return self._json(405, {"error": "HEAD is available for health, readiness and file responses"})

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", self._cors_origin())
        self.send_header("Vary", "Origin")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, X-API-Key, X-Goog-Api-Key, X-ClipsMe-Owner-Token, Authorization")
        self.send_header("Access-Control-Expose-Headers", "Content-Disposition, X-ClipsMe-Trimmed, X-ClipsMe-Captions-Burned")
        self.end_headers()

    def do_POST(self):
        u = self._request_url()
        if u.path == "/analyze":
            auth_ok, auth_err = _authorize_admin(self.headers)
            if not auth_ok:
                return self._json(403, {"error": auth_err})
            if not self._rate_allowed():
                return
            length = _safe_content_length(self.headers, 16384)
            if length is None:
                return self._json(400, {"error": "invalid payload size"})
            try:
                data = json.loads(self.rfile.read(length).decode("utf-8", "ignore"))
            except Exception:
                return self._json(400, {"error": "invalid JSON"})
            if not isinstance(data, dict):
                return self._json(400, {"error": "invalid JSON body"})
            url_in = str(data.get("url") or "").strip()
            if not url_in or _source_host(url_in) not in ALLOWED_HOSTS or data.get("file"):
                return self._json(400, {"error": "a supported source URL is required"})
            min_len = _safe_float(data.get("min_len"), 60.0, 60.0, 600.0)
            max_len = _safe_float(data.get("max_len"), 72.0, min_len, 900.0)
            res, err = method1_analyze(
                url=url_in,
                min_len=min_len,
                max_len=max_len,
                count=_safe_int(data.get("count"), 10, 1, 24),
                lang=re.sub(r"[^a-zA-Z0-9_-]", "", str(data.get("lang") or "en")) or "en",
            )
            return self._json(200, res) if res else self._json(502, {"error": "analysis failed"})
        if u.path == "/upload":
            return self._json(403, {"error": "source uploads require the PC helper"})
        if u.path in ("/ai-keys", "/proxy", "/cookies"):
            if not ENABLE_RUNTIME_SETTINGS:
                return self._json(403, {"error": "manage settings through the deployment secret store"})
            auth_ok, auth_err = _authorize_admin(self.headers)
            if not auth_ok:
                return self._json(403, {"error": auth_err})
        if u.path == "/ai-keys":
            length = _safe_content_length(self.headers, 8192)
            if length is None:
                return self._json(400, {"error": "invalid payload size"})
            try:
                data = json.loads(self.rfile.read(length).decode("utf-8", "ignore"))
            except Exception:
                return self._json(400, {"error": "invalid JSON body"})
            if not isinstance(data, dict):
                return self._json(400, {"error": "invalid JSON body"})
            with RUNTIME_CFG_LOCK:
                if data.get("clear"):
                    if os.path.exists(RUNTIME_AI_KEYS_FILE):
                        try:
                            os.remove(RUNTIME_AI_KEYS_FILE)
                        except OSError:
                            pass
                else:
                    cur = _load_runtime_ai_keys()
                    for k in ("GEMINI_API_KEY", "GROQ_API_KEY", "OPENAI_API_KEY"):
                        if k in data:
                            val = str(data.get(k) or "").strip()
                            if val:
                                cur[k] = val
                            else:
                                cur.pop(k, None)
                    os.makedirs(CACHE_DIR, exist_ok=True)
                    with open(RUNTIME_AI_KEYS_FILE, "w", encoding="utf-8") as af:
                        json.dump(cur, af)
                    try:
                        os.chmod(RUNTIME_AI_KEYS_FILE, 0o600)
                    except OSError:
                        pass
            return self._json(200, {
                "ok": True,
                "whisper": _whisper_configured(),
                "opencv": _has_mod("cv2"),
                "llm": _llm_configured(),
                "aiKeys": {
                    "gemini": bool(active_ai_key("GEMINI_API_KEY")),
                    "groq": bool(active_ai_key("GROQ_API_KEY")),
                    "openai": bool(active_ai_key("OPENAI_API_KEY")),
                },
            })
        if u.path == "/proxy":
            length = _safe_content_length(self.headers, 8192)
            if length is None:
                return self._json(400, {"error": "invalid payload size"})
            try:
                body = self.rfile.read(length).decode("utf-8", "ignore")
                data = json.loads(body) if body.strip().startswith("{") else {"proxy": body}
            except Exception:
                return self._json(400, {"error": "invalid JSON body"})
            with RUNTIME_CFG_LOCK:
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
        length = _safe_content_length(self.headers, 524288)
        if length is None:
            return self._json(400, {"error": "invalid payload size"})
        try:
            body = self.rfile.read(length).decode("utf-8", "ignore")
            data = json.loads(body) if body.strip().startswith("{") else {"cookies": body}
        except Exception:
            return self._json(400, {"error": "invalid JSON body"})
        env_path = os.environ.get("YTDLP_COOKIES_FILE", "").strip()
        with RUNTIME_CFG_LOCK:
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
        u = self._request_url()
        if u.path in ("/ai-keys", "/proxy", "/cookies"):
            if not ENABLE_RUNTIME_SETTINGS:
                return self._json(403, {"error": "manage settings through the deployment secret store"})
            auth_ok, auth_err = _authorize_admin(self.headers)
            if not auth_ok:
                return self._json(403, {"error": auth_err})
        if u.path == "/ai-keys":
            with RUNTIME_CFG_LOCK:
                try:
                    if os.path.exists(RUNTIME_AI_KEYS_FILE):
                        os.remove(RUNTIME_AI_KEYS_FILE)
                except OSError:
                    pass
            return self._json(200, {
                "ok": True,
                "whisper": _whisper_configured(),
                "opencv": _has_mod("cv2"),
                "llm": _llm_configured(),
                "aiKeys": {
                    "gemini": bool(active_ai_key("GEMINI_API_KEY")),
                    "groq": bool(active_ai_key("GROQ_API_KEY")),
                    "openai": bool(active_ai_key("OPENAI_API_KEY")),
                },
            })
        if u.path == "/proxy":
            with RUNTIME_CFG_LOCK:
                try:
                    if os.path.exists(RUNTIME_PROXY_FILE):
                        os.remove(RUNTIME_PROXY_FILE)
                except OSError:
                    pass
                px, px_src = active_proxy_info()
            return self._json(200, {"ok": True, "proxySaved": bool(px), "proxySource": px_src})
        if u.path != "/cookies":
            return self._json(404, {"error": "not found"})
        with RUNTIME_CFG_LOCK:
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
        if not _charge_youtube_request(endpoint):
            return self._json(429, {"error": {"message": "daily YouTube request budget reached"}})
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
                raw = resp.read(5_000_000)
                status = resp.status
        except HTTPError as he:
            raw = he.read(1_000_000)
            status = he.code
        except Exception as exc:
            return self._json(502, {"error": {"message": "YouTube API request failed"}})
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(raw)

    def do_GET(self):
        u = self._request_url()
        if u.path in ("/yt-api", "/info", "/captions", "/download") and not self._rate_allowed():
            return
        if u.path == "/readiness":
            ready = bool(shutil.which("ffmpeg") and (shutil.which("yt-dlp") or _has_mod("yt_dlp")))
            return self._json(200 if ready else 503, {"ok": ready})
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
                "hasFfmpeg": bool(shutil.which("ffmpeg")),
                "ffmpegClip": bool(shutil.which("ffmpeg")),
                "revision": os.environ.get("RENDER_GIT_COMMIT", "")[:12],
                "clipResolution": "1080p",
                "minHighlightSeconds": 60,
                "whisper": _whisper_configured(),
                "opencv": _has_mod("cv2"),
                "llm": _llm_configured(),
                "aiKeys": {
                    "gemini": bool(active_ai_key("GEMINI_API_KEY")),
                    "groq": bool(active_ai_key("GROQ_API_KEY")),
                    "openai": bool(active_ai_key("OPENAI_API_KEY")),
                },
                "hasPotScript": os.path.isfile(POT_SCRIPT),
                "potErr": "Unavailable" if POT_LAST_ERR else "",
                "warpReady": warp_alive(),
                "warpErr": "Unavailable" if WARP_LAST_ERR else "",
                "lastItReason": "Unavailable" if LAST_IT_REASON else "",
                "ytdlpVersion": YTDLP_VERSION,
                "ownerTokenRequired": True,
                "adminConfigured": ENABLE_RUNTIME_SETTINGS and bool(os.environ.get("CLIPSME_OWNER_TOKEN", "").strip()),
                "lastDownload": LAST_DOWNLOAD_STATUS,
            })
        if u.path == "/yt-api":
            return self._yt_api(parse_qs(u.query))
        if u.path == "/info":
            q = parse_qs(u.query)
            url = (q.get("url") or [""])[0].strip()
            yt_id = _extract_yt_id(url)
            if not yt_id:
                return self._json(400, {"error": "valid YouTube url required"})
            if q.get("highlights") == ["1"]:
                replay = _replay_info(yt_id)
                if replay:
                    return self._json(200, replay)
            info, lines = _fetch_yt_info_and_captions(yt_id)
            if info and q.get("highlights") == ["1"]:
                info["lines"] = lines
            return self._json(200, info) if info else self._json(502, {"error": "could not fetch video info"})
        if u.path == "/captions":
            q = parse_qs(u.query)
            url = (q.get("url") or [""])[0].strip()
            lang = re.sub(r"[^a-zA-Z0-9_-]", "", (q.get("lang") or ["en"])[0]) or "en"
            yt_id = _extract_yt_id(url)
            if not yt_id:
                return self._json(400, {"error": "valid YouTube url required"})
            _, lines = _fetch_yt_info_and_captions(yt_id, lang)
            return self._json(200, {"lang": lang, "lines": [{"t": x["t"], "text": x["text"]} for x in lines]}) if lines else self._json(404, {"error": "no captions found", "lines": []})
        if u.path == "/analyze":
            auth_ok, auth_err = _authorize_admin(self.headers)
            if not auth_ok:
                return self._json(403, {"error": auth_err})
            if not self._rate_allowed():
                return
            q = parse_qs(u.query)
            url_in = (q.get("url") or [""])[0].strip()
            if not url_in or _source_host(url_in) not in ALLOWED_HOSTS or q.get("file"):
                return self._json(400, {"error": "a supported source URL is required"})
            min_len = _safe_float((q.get("min_len") or ["60"])[0], 60.0, 60.0, 600.0)
            max_len = _safe_float((q.get("max_len") or ["72"])[0], 72.0, min_len, 900.0)
            res, err = method1_analyze(
                url=url_in,
                min_len=min_len,
                max_len=max_len,
                count=_safe_int((q.get("count") or ["10"])[0], 10, 1, 24),
                lang=re.sub(r"[^a-zA-Z0-9_-]", "", (q.get("lang") or ["en"])[0]) or "en",
            )
            return self._json(200, res) if res else self._json(502, {"error": "analysis failed"})
        if u.path == "/clip":
            return self._json(403, {"error": "source clipping requires the PC helper"})
        if u.path == "/download":
            q = parse_qs(u.query, keep_blank_values=True)
            url = (q.get("url") or [""])[0].strip()
            quality = (q.get("quality") or ["1080"])[0]
            if not re.fullmatch(r"\d{3,4}", quality):
                quality = "1080"
            if not url:
                return self._json(400, {"error": "missing url"})
            if _source_host(url) not in ALLOWED_HOSTS:
                return self._json(400, {"error": "host not allowed"})
            start_s = q.get("start", [""])[0].strip()
            end_s = q.get("end", [""])[0].strip()
            if ("start" in q or "end" in q) and not _valid_range(start_s,end_s):
                return self._json(400, {"error":"valid start and end seconds required"})
            path, err = fetch(url, quality)
            if not path:
                if err == "YouTube bot-check":
                    return self._json(502, {"code": "youtube_bot_check", "error": err})
                if _region_unavailable(err):
                    return self._json(403, {"code": "youtube_region_unavailable", "error": "Video unavailable in this region"})
                return self._json(502, {"error": "platform media download failed"})
            trimmed = "0"
            burned = "0"
            ratio = (q.get("ratio") or ["9:16"])[0].strip()
            fx_s = (q.get("fx") or ["0.5"])[0].strip()
            crop_mode = (q.get("cropmode") or [""])[0].strip().lower()
            burn_caps = (q.get("burncaps") or ["0"])[0] == "1"
            if start_s:
                fx_v = float(fx_s) if re.fullmatch(r"0(\.\d+)?|1(\.0+)?", fx_s) else 0.5
                s_val, e_val = float(start_s), float(end_s)
                cues = []
                if burn_caps:
                    cap_lang = re.sub(r"[^a-zA-Z0-9_-]", "", (q.get("caplang") or ["en"])[0]) or "en"
                    yt_id = _extract_yt_id(url)
                    if yt_id:
                        _, yt_lines = _fetch_yt_info_and_captions(yt_id, cap_lang)
                        cues = _filter_cues_for_range(yt_lines, s_val, e_val)
                cap_style = (q.get("capstyle") or ["gold"])[0].strip().lower()
                cap_pos = (q.get("cappos") or ["bottom"])[0].strip().lower()
                cap_size = (q.get("capsize") or ["md"])[0].strip().lower()
                t_path = None
                err = None
                if cues:
                    t_path, err = trim_and_crop_clip(path, s_val, e_val, ratio, fx_v, crop_mode, cues, cap_style, cap_pos, cap_size)
                    if t_path:
                        burned = "1"
                if not t_path:
                    t_path, err = trim_and_crop_clip(path, s_val, e_val, ratio, fx_v, crop_mode)
                if not t_path:
                    return self._json(502, {"error": "Full HD clip encoding failed"})
                path = t_path
                trimmed = "1"
            name = os.path.basename(path)
            self.send_response(302)
            self.send_header("Location", _file_redirect(name, trimmed, burned))
            self.send_header("Cache-Control", "private, no-store")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Expose-Headers", "Content-Disposition, X-ClipsMe-Trimmed, X-ClipsMe-Captions-Burned")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        m = re.fullmatch(r"/file/([0-9a-f]{16}\.mp4)", u.path)
        if m:
            q = parse_qs(u.query)
            if not _file_authorized(m.group(1), q):
                return self._json(404, {"error": "file not found"})
            path = os.path.join(CACHE_DIR, m.group(1))
            if not os.path.exists(path):
                return self._json(404, {"error": "file not found"})
            is_trim = (q.get("trimmed") or ["0"])[0] == "1"
            is_burned = (q.get("burned") or ["0"])[0] == "1"
            dl_name = "clipsme-clip.mp4" if is_trim else m.group(1)
            size = os.path.getsize(path)
            if size >= MAX_OUTPUT_BYTES:
                return self._json(413, {"error": "media exceeds the output limit"})
            self.send_response(200)
            self.send_header("Content-Type", "video/mp4")
            self.send_header("Content-Length", str(size))
            self.send_header("Content-Disposition",
                             f'attachment; filename="{dl_name}"')
            self.send_header("Cache-Control", "private, no-store")
            self.send_header("X-ClipsMe-Trimmed", "1" if is_trim else "0")
            self.send_header("X-ClipsMe-Captions-Burned", "1" if is_burned else "0")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Expose-Headers", "Content-Disposition, X-ClipsMe-Trimmed, X-ClipsMe-Captions-Burned")
            self.end_headers()
            if self.command != "HEAD":
                with open(path, "rb") as f:
                    shutil.copyfileobj(f, self.wfile)
            return
        return self._json(404, {"error": "not found"})


if __name__ == "__main__":
    pot_ok = ensure_pot_server()
    threading.Thread(target=ensure_warp_proxy, daemon=True).start()
    print(f"clipsme extractor listening on :{PORT} (cache {CACHE_DIR}, pot={pot_ok})", flush=True)
    ExtractorHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
