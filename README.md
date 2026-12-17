# ClipsMe hosted extractor

This repository supplies the hosted ClipsMe media API. Start it locally with
`docker compose up --build` and check
`http://127.0.0.1:8080/v1/readiness`. The default Compose configuration binds
to loopback, limits CPU, memory and process count, and keeps the root filesystem
read-only.

Use `/v1/info`, `/v1/captions`, `/v1/download` and `/v1/yt-api` from new
clients. Legacy routes remain available for older frontend versions. A successful
download redirects to a same-service file URL signed for five minutes. Keep the
signing key private. The process uses an ephemeral key when no secret is supplied.

The hosted extractor handles linked media. Files selected in the ClipsMe
browser stay in the browser or go to the same-origin Windows helper with user
consent. Analysis is operator-only. Configure provider keys, the owner token,
and a read-only cookie file through the deployment secret manager. See
`.env.example` for process settings. Compose does not automatically inject
those values into the service. Pass secrets via the hosting platform or a
local, ignored Compose override.

The Cloudflare Worker only redirects. Configure its HTTPS `UPSTREAM` to point
to the hosted extractor's `/v1` base when using it for platform pages. The source
must match the Worker embedded in the frontend. The scheduled media worker and
tenant database are separate from this legacy extraction service.

Run the offline contract tests with `python -B -m unittest discover -v`.
See the [ClipsMe release runbook](https://github.com/ahmedfarazrajpoot/clipsme/blob/main/OPERATIONS.md)
for staging tests, egress policy, alerts, and rollback.
