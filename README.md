# ClipsMe extractor server — own yt-dlp route (the real download solution)

Free Piped/Invidious routes keep dying (410 Gone, 502, empty answers), and the
Cloudflare Worker alone can only relay direct .mp4/.webm file links — it cannot
pull a video out of a YouTube/TikTok page. This server is the route that does
that: it runs yt-dlp on a machine the owner controls and hands back a direct
file link. The Worker then uses it as its UPSTREAM.

## Files

- `server.py` — tiny server, no dependencies beyond yt-dlp. `GET /health`,
  `GET /download?url=<page>&quality=720` → 302 to the direct file.
  Only the 13 allowed platform hosts are accepted. Nothing is stored.
- `Dockerfile` / `docker-compose.yml` — python:3.12-slim + ffmpeg + yt-dlp.
- `clipsme-worker-with-upstream.js` — the same Worker code already live at
  `clipsme-downloader`, with `UPSTREAM = "__EXTRACTOR_URL__"` to fill in.

## Deploy (pick one — the server needs a machine; a Worker cannot run yt-dlp)

1. **Cheapest reliable: VPS, ~$5/month** — Hetzner (Germany) or DigitalOcean.
   `docker compose up -d --build`, open port 8080 only to Cloudflare, or
   put Cloudflare Tunnel in front so no port is public at all.
2. **Free tier that can work: Oracle Cloud Free Tier** (Ampere ARM, always-free
   VM) — same Docker steps. Free, but setup takes ~30–60 min and the account
   needs a card on file for verification.
3. **Not free / not reliable for this:** Fly.io / Render free tiers sleep and
   have small disks; they work for a test, not for daily use.

No VPS has been bought and no server is deployed yet — that needs the owner's
choice (host + payment/card) and cannot be done from here alone.

## Wire it in (after the server is live)

1. In `clipsme-worker-with-upstream.js`, replace `__EXTRACTOR_URL__` with the
   server URL, e.g. `https://extractor.clipsme.pages.dev` or the Tunnel URL.
2. Deploy the Worker:
   `python3 ~/workspace/custom-connectors/custom.cloudflare/bin/deploy_worker.py clipsme-downloader clipsme-worker-with-upstream.js`
   (subdomain enable is a POST; the helper in the connector does the PUT —
   re-enable the subdomain if the URL 404s.)
3. Verify live:
   - `curl "https://<server>/health"` → `{"ok": true}`
   - `curl -i "https://clipsme-downloader.abduljawadwains.workers.dev/?url=<page>"`
     → 302 to a direct video file (not 502).
   - Then test one real download on https://clipsme.pages.dev/ in the owner's
     own browser and check the file plays in a media player.
4. The site already tries the saved Worker first on every Download, so once
   UPSTREAM is set, no site change is needed — the Worker route becomes the
   first route and the free Piped/Invidious routes stay as backup behind the
   one-tap consent bar.

## Verified test results (2026-12-02, this VM, yt-dlp 2026.11.23)

- `GET /health` → `200 {"ok": true}`; `GET /download` (no url) → `400`.
- Normal YouTube video (Rick Astley `dQw4w9WgXcQ`, 480p): `/download`
  → 302 to an absolute `/file/df8a63216ce93ca5.mp4` URL, file **17 MB,
  H.264 854x480 + AAC, duration 213.09s** (ffprobe-verified) — a real
  playable MP4. (First run picked AV1; the format chain now prefers
  AVC1/H.264 first.)
- MrBeast test link (`Ah_uuTwGOYU`, 720p): yt-dlp itself fails with
  `ERROR: [youtube] Ah_uuTwGOYU: Sign in to confirm you're not a bot`
  and the server returns `502 {"error": "YouTube bot-check for this
  video — needs cookies or a residential proxy"}`. This video is
  bot-checked from datacenter IPs; most other videos are not.
- Fix for that one video: export YouTube cookies from a signed-in
  browser into `cookies.txt` and set `YTDLP_COOKIES_FILE`, or set
  `YTDLP_PROXY` to a residential proxy (~$7–10/GB). The server supports
  both; neither is set up yet because no cookies/proxy have been
  provided.

## Cost / limits (honest)

- VPS ~$5/month + domain already owned. YouTube still rate-limits datacenter
  IPs sometimes — a residential proxy (~$7–10/GB) is the backup for that, and
  was already explained to the owner on 2026-12-02; none bought.
- This server is for the owner's own videos or videos they have permission to
  reuse. It does not bypass platform protections beyond what yt-dlp resolves
  from a public page.
