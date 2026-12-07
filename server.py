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
import platform
import re
import shutil
import socket
import subprocess
import sys
import tarfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, unquote, urlencode, urlparse
from urllib.request import HTTPHandler, HTTPSHandler, ProxyHandler, Request, build_opener, urlopen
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


_IT_VISITOR_VAL = ""
_IT_VISITOR_AT = 0.0
_IT_CONSENT_COOKIE = "CONSENT=YES+cb; SOCS=CAESEwgDEgk0OTM1MDE2NzEaAmVuIAEaBgiA_LyoBg; YSC=DwKYExXM6hI; VISITOR_INFO1_LIVE=oFPXFMrLYLo"
_IT_CLIENTS = [
    {
        "clientName": "ANDROID_VR",
        "clientVersion": "1.65.10",
        "userAgent": "com.google.android.apps.youtube.vr.oculus/1.65.10 (Linux; U; Android 12L; eureka-user Build/SQ3A.220605.009.A1) gzip",
        "apiKey": "",
        "clientId": "28",
    },
    {
        "clientName": "ANDROID",
        "clientVersion": "20.10.38",
        "userAgent": "com.google.android.youtube/20.10.38 (Linux; U; Android 11) gzip",
        "apiKey": "AIzaSyA8eiZmM1FaDVjRy-df2KTyQ_vz_yYM39w",
        "clientId": "3",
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
    return build_opener(HTTPHandler(), HTTPSHandler())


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
        html = opener.open(req, timeout=8).read().decode("utf-8", "ignore")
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
    with opener.open(req, timeout=90) as resp, open(out_path, "wb") as wf:
        shutil.copyfileobj(resp, wf)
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
            "gl": "US",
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
            data = json.loads(opener.open(req, timeout=12).read().decode("utf-8", "ignore"))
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
            wgcf_bin = os.path.join(WARP_DIR, "wgcf")
            wp_bin = os.path.join(WARP_DIR, "wireproxy")
            if not os.path.isfile(wgcf_bin):
                u = "https://github.com/ViRb3/wgcf/releases/download/v2.3.1/wgcf_2.3.1_linux_amd64"
                with urlopen(Request(u, headers={"User-Agent": BROWSER_UA}), timeout=30) as r, open(wgcf_bin + ".tmp", "wb") as f:
                    shutil.copyfileobj(r, f)
                os.chmod(wgcf_bin + ".tmp", 0o755)
                os.replace(wgcf_bin + ".tmp", wgcf_bin)
            if not os.path.isfile(wp_bin):
                u2 = "https://github.com/windtf/wireproxy/releases/download/v1.1.3/wireproxy_linux_amd64.tar.gz"
                tgz = os.path.join(WARP_DIR, "wireproxy.tgz")
                with urlopen(Request(u2, headers={"User-Agent": BROWSER_UA}), timeout=30) as r, open(tgz, "wb") as f:
                    shutil.copyfileobj(r, f)
                with tarfile.open(tgz, "r:gz") as tf:
                    for m in tf.getmembers():
                        if m.isfile() and os.path.basename(m.name) == "wireproxy":
                            src = tf.extractfile(m)
                            if src:
                                with src, open(wp_bin + ".tmp", "wb") as dst:
                                    shutil.copyfileobj(src, dst)
                                os.chmod(wp_bin + ".tmp", 0o755)
                                os.replace(wp_bin + ".tmp", wp_bin)
                            break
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


def fetch(url, quality):
    """Download+merge url to cache, return (filename, error)."""
    global LAST_DOWNLOAD_STATUS, LAST_IT_REASON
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
        warp_socks = ""
        if is_yt:
            yt_id = _extract_yt_id(url)
            it_ok, it_reason = _try_innertube_2amb(yt_id, quality, out, cookies_path=cookies_path, proxy_url=proxy_url)
            LAST_IT_REASON = it_reason
            if it_ok:
                prune_cache()
                LAST_DOWNLOAD_STATUS = "OK"
                return out, None
            if not proxy_url and ensure_warp_proxy():
                warp_http = f"http://127.0.0.1:{WARP_HTTP_PORT}"
                warp_socks = f"socks5h://127.0.0.1:{WARP_SOCKS_PORT}"
                it_ok2, it_reason2 = _try_innertube_2amb(yt_id, quality, out, cookies_path="", proxy_url=warp_http)
                if it_reason2:
                    LAST_IT_REASON = "warp:" + it_reason2
                if it_ok2:
                    prune_cache()
                    LAST_DOWNLOAD_STATUS = "OK"
                    return out, None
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
            if use_cookies and cookies_path and not (not proxy_url and warp_socks):
                cmd += ["--cookies", cookies_path]
            effective_proxy = proxy_url or warp_socks
            if effective_proxy:
                cmd += ["--proxy", effective_proxy]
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
                "hasFfmpeg": bool(shutil.which("ffmpeg")),
                "hasPotScript": os.path.isfile(POT_SCRIPT),
                "potErr": POT_LAST_ERR,
                "warpReady": warp_alive(),
                "warpErr": WARP_LAST_ERR,
                "lastItReason": LAST_IT_REASON,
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
    threading.Thread(target=ensure_warp_proxy, daemon=True).start()
    print(f"clipsme extractor listening on :{PORT} (cache {CACHE_DIR}, pot={pot_ok})", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
