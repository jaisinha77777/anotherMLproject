# RVCrypt

Anonymous, dark-horror micro-blog. People bury short stories; every story **rots
and is permanently deleted 13 minutes after it's published**. Nothing is written
to disk — the store is in-memory and ephemeral by design.

Single file (`server.js`), **zero npm dependencies**. Scales across all CPU cores
via Node's `cluster` module.

## Run locally

```bash
node server.js
# open http://localhost:6613
```

Environment knobs:

| Var          | Default      | Meaning                                                        |
|--------------|--------------|----------------------------------------------------------------|
| `PORT`       | `6613`       | Port to listen on                                              |
| `WORKERS`    | CPU count    | Number of HTTP worker processes                                |
| `TRUST_PROXY`| off          | Trust `X-Forwarded-For`. **Only** enable behind a proxy you control |

## Architecture

```
browsers ──HTTP──> [ workers x N ]  ── post ─────> [ primary ]
                     serve cached         <─ feed/stats ─  owns the only story store,
                     gzip buffers          (IPC, 1/s)      reaps expired, rate-limits posts
```

- **Primary**: single source of truth. Holds the story `Map`, reaps anything past
  its 13-minute mark every second, builds one gzipped feed buffer, and broadcasts
  it (plus aggregate stats) to every worker over IPC.
- **Workers** (one per core): stateless HTTP front-ends sharing the port. Answer
  `GET /` and `GET /api/stories` straight from their local cached buffer — no
  per-request work, no IPC on the read path. `POST`s are validated locally and
  relayed to the primary.
- **Bounded by design**: `FEED_LIMIT` caps response size, `MAX_STORIES` caps
  memory, body/title limits and per-IP rate limits cap abuse. Load can't make any
  of these grow without bound.

### Endpoints
| Method | Path            | Purpose                                  |
|--------|-----------------|------------------------------------------|
| GET    | `/`             | The page                                 |
| GET    | `/api/stories`  | Current live feed (gzipped, cached)      |
| POST   | `/api/stories`  | Bury a story `{title?, body}`            |
| GET    | `/healthz`      | Liveness JSON (rate-limit exempt)        |
| GET    | `/metrics`      | Prometheus-style counters                |

## Deploy with HTTPS + auto-restart (recommended)

Uses Docker Compose. **Caddy** terminates TLS (automatic Let's Encrypt certs) and
reverse-proxies to the app; `restart: unless-stopped` supervises the app and
brings it back after a crash or reboot.

1. Point a DNS `A` record at the host.
2. Edit `Caddyfile` — replace `crypt.example.com` with your domain.
3. `docker compose up -d --build`

The app is never exposed to the host directly; only Caddy is. `TRUST_PROXY=1` is
set for the app because only Caddy can reach it, and Caddy overwrites
`X-Forwarded-For` with the real client address (so clients can't spoof it to dodge
rate limits).

## Deploy without Docker (PM2)

```bash
npm i -g pm2
pm2 start ecosystem.config.js
pm2 save && pm2 startup     # survive reboots
```

PM2 runs the app in **fork** mode (the app clusters itself; PM2 just keeps the
primary alive). Put TLS in front separately (nginx/Caddy) if you expose it.

## Deploy on Render (free, no card)

Builds from the `Dockerfile` and serves over HTTPS at `https://<name>.onrender.com`.

1. Push this repo to GitHub (or GitLab).
2. Render Dashboard → **New + → Blueprint** → connect the repo. It reads
   [`render.yaml`](render.yaml) and creates the service.
   (Or **New + → Web Service**, pick the repo, choose the Docker runtime.)

Free-tier caveats: ~0.1 CPU / 512 MB (so `WORKERS=1`, set in the blueprint), and
the service **sleeps after ~15 min idle** then cold-starts — not true 24/7, and a
restart clears stories (they expire in 13 min regardless).

## Anonymous deployment (Tor hidden service)

For running the site without tying it to your identity. Reachable only as a
`.onion`, so there's **no domain registrar, no DNS, no public IP, no TLS
certificate authority, and no Certificate Transparency logs** — and Tor hides the
host's IP. Free, and works on any always-on Linux box (including a home Pi).

```bash
docker compose -f docker-compose.tor.yml up -d --build
# read your address:
docker compose -f docker-compose.tor.yml exec tor onions
```

The `tor-keys` volume **is** your `.onion` identity — back it up to keep the same
address, delete it to rotate. A no-Docker variant (install Tor + a `torrc`
snippet) is in [`deploy/tor/torrc`](deploy/tor/torrc).

> Behind Tor, every request reaches the app from the local Tor daemon, so all
> visitors share one source IP and the per-IP rate limits become global. Fine for
> a small site; the limits can be raised if needed.

### Operator anonymity checklist
- **Free cloud "always free" tiers (Oracle/GCP) require government ID + a credit
  card** — that links the server to you even though it's free. For anonymity,
  prefer Tor (above) or a VPS/domain paid anonymously (e.g. crypto).
- **Bind to localhost** behind Tor/a proxy: run with `HOST=127.0.0.1` so the app
  is never reachable directly on the LAN/internet.
- **Keep `TRUST_PROXY` off** unless a proxy *you* control sits in front.
- **Use a throwaway identity** for any host signup, email, and (if you must use
  one) git remote — never your real name/handle.
- **Don't administer the box from your home connection** in the clear if you want
  to hide that you run it (manage over Tor/VPN).

## Known limitations

- **In-memory only** — a restart clears all stories.
- **Single machine** — saturates one box's cores; multi-machine would need a
  shared store (e.g. Redis) + load balancer.
- **No moderation** — anonymous + auto-deleting. Add reporting/admin-purge before
  exposing publicly.
- **Primary is a single point of failure** within the box — the supervisor
  (Docker/PM2) is what restarts it.
