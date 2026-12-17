FROM node:22-bookworm-slim@sha256:bb1bfa8eeb0ecbb463fc52f1b689d147b73f53cc57ab6cf0d22eb27504e27070 AS bgutil
RUN apt-get update && apt-get install -y --no-install-recommends git ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && git clone --depth 1 --single-branch --branch 2.0.2 https://github.com/Brainicism/bgutil-ytdlp-pot-provider.git /opt/bgutil \
    && test "$(git -C /opt/bgutil rev-parse HEAD)" = 26475e9d3665b972c4aeb83b4dbaafcf64b88438
WORKDIR /opt/bgutil/server
RUN npm ci --no-audit --no-fund && npx tsc && npm prune --omit=dev

FROM python:3.12-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir "yt-dlp[default,curl-cffi]==2026.12.6" "yt-dlp-ejs==0.9.0" \
        "bgutil-ytdlp-pot-provider==2.0.2" "opencv-python-headless==4.13.0.92"
COPY --from=bgutil /usr/local/bin/node /usr/local/bin/node
COPY --from=bgutil /opt/bgutil/server /opt/bgutil/server
WORKDIR /app
COPY server.py .
RUN mkdir -p /app/cache && chown 10001:10001 /app/cache
USER 10001:10001
EXPOSE 8080
CMD ["python3", "server.py"]
