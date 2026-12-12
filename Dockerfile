FROM node:22-bookworm-slim AS bgutil
RUN apt-get update && apt-get install -y --no-install-recommends git ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && git clone --depth 1 --single-branch https://github.com/Brainicism/bgutil-ytdlp-pot-provider.git /opt/bgutil
WORKDIR /opt/bgutil/server
RUN npm ci --no-audit --no-fund && npx tsc && npm prune --omit=dev

FROM python:3.12-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir -U "yt-dlp[default,curl-cffi]" bgutil-ytdlp-pot-provider opencv-python-headless
COPY --from=bgutil /usr/local/bin/node /usr/local/bin/node
COPY --from=bgutil /opt/bgutil/server /opt/bgutil/server
WORKDIR /app
COPY server.py .
EXPOSE 8080
CMD ["python3", "server.py"]
