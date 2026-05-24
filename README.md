# SpotMatch

[![CI](https://github.com/brownofficial69/SpotMatch/actions/workflows/ci.yml/badge.svg)](https://github.com/brownofficial69/SpotMatch/actions/workflows/ci.yml)

Real-time music compatibility social network. When two users in the same area listen to the same song at the same moment, they get matched.

The backend polls each connected user's Spotify or Apple Music, groups them into geospatial buckets, and fires a `SONG_MATCH` event over WebSocket the instant a co-located pair lands on the same track.

---

## Quick start

```bash
# 1. Copy the env template and fill in real values
cp app/.env.example .env
# Required: JWT_SECRET_KEY, SPOTIFY_CLIENT_ID, SPOTIFY_REDIRECT_URI,
#           CURRENT_DEK_HEX (openssl rand -hex 32), SERVER_SECRET_KEY,
#           APPLE_MUSIC_DEV_TOKEN (ES256-signed developer token)

# 2. Bring up postgres + redis-stack + api (hot-reload enabled)
docker compose up -d

# 3. Apply migrations
docker compose exec api alembic upgrade head

# 4. Smoke test
curl http://localhost:8000/health
# → {"status":"ok","websocket_connections":0,"active_geo_buckets":0}
```

API is live at `http://localhost:8000`, Prometheus metrics at `/metrics`, interactive docs at `/docs`.

---

## How it works

```
Mobile client
  POST /api/v1/location           ──┐
  POST /api/v1/auth/spotify/start   │
  WS   /ws/{user_id}?token=...      │
                                    │
                                    ▼
                          ┌────────────────────┐
                          │   FastAPI gateway  │
                          └─────────┬──────────┘
                                    │
       ┌────────────────────────────┼─────────────────────────┐
       │                            │                         │
       ▼                            ▼                         ▼
 ┌──────────────┐        ┌──────────────────┐       ┌──────────────────┐
 │ Playback     │ 20s    │ Match Scanner    │ 20s   │ Stale-Bucket     │
 │ Poller       │ tick   │                  │ tick  │ Reconciler 300s  │
 │              │        │  per H3 bucket:  │       │                  │
 │ Spotify /    │        │   inverted index │       │ prunes ghost     │
 │ Apple Music  │        │   track→[users]  │       │ users from       │
 │              │        │   ≥2 listeners?  │       │ expired presence │
 └──────┬───────┘        │     SET NX dedup │       └──────────────────┘
        │                │     Bloom block  │
        ▼                │     persist row  │
 ┌──────────────┐        │     publish WS   │
 │ Redis        │◀───────┤                  │
 │ presence:*   │        └────────┬─────────┘
 │ geo:bucket:* │                 │
 └──────────────┘                 ▼
                          ┌──────────────────┐
                          │ ws:user:{uid}    │  ← multi-worker fan-out
                          │ Redis pub/sub    │
                          └────────┬─────────┘
                                   │
                          back out to user's
                          WebSocket connection
```

Three background loops launched in `app.main` lifespan:

1. **Playback Poller** (every 20s) — fetches currently-playing tracks for all WS-connected users, writes `track_internal_id` into each user's Redis presence hash.
2. **Match Scanner** (every 20s) — iterates active H3 buckets, builds inverted index `track → [users]`, dedupes via Redis `SET NX` (120s TTL), Bloom-filters out blocked pairs, persists a `matches` row, broadcasts `SONG_MATCH` over WebSocket pub/sub.
3. **Stale-Bucket Reconciler** (every 5min) — sweeps `geo:active_buckets`, removes ghost user IDs whose presence hash expired, prunes empty buckets.

Cross-provider matching uses `sha256(ISRC)` as the join key — so a Spotify listener and an Apple Music listener on the same recording produce the same `internal_id` and can match.

---

## Tech stack

- **Python 3.12**, FastAPI 0.111, SQLAlchemy 2.0 (async), Pydantic 2
- **PostgreSQL 16** — users, OAuth tokens (AES-256-GCM encrypted at rest), blocks, matches
- **Redis Stack** — presence hashes, H3 bucket SETs, Lua-script rate limiter, RedisBloom block filters, WS/SSE pub/sub
- **H3** geospatial indexing (resolution 5, ≈253 km² cells)
- **Alembic** migrations, **Prometheus** metrics, **structlog** JSON logging

---

## API surface

| Method | Path | Auth | Notes |
|---|---|---|---|
| POST | `/api/v1/auth/register` | none | email + password (min 8 chars), returns JWT |
| POST | `/api/v1/auth/login` | none | returns JWT |
| POST | `/api/v1/auth/spotify/start` | bearer | rate-limited 3/min/user |
| POST | `/api/v1/auth/spotify/callback` | none (state-gated) | persists encrypted tokens |
| POST | `/api/v1/auth/apple-music` | bearer | stores Music-User-Token in presence hash |
| POST | `/api/v1/location` | bearer | rate-limited 6/min/user, rejects null-island |
| GET | `/api/v1/matches` | bearer | last 50 matches involving the user |
| POST | `/api/v1/matches/{id}/respond` | bearer | `accepted` or `declined`, 409 if already responded |
| POST | `/api/v1/sync/negotiate` | bearer | returns SSE ticket (30s TTL) |
| GET | `/api/v1/sync/stream?ticket=…` | ticket | SSE event stream |
| WS | `/ws/{user_id}?token=…` | JWT query param | token's `sub` must match `user_id` |
| GET | `/health`, `/metrics` | none | Prometheus exposition on `/metrics` |

Full interactive docs at `http://localhost:8000/docs` once the stack is up.

---

## Tests

```bash
# With the docker stack running, run pytest INSIDE the api container
# (avoids host Python/SQLAlchemy version skew):
docker compose exec -T api pytest tests/ -v
```

13 integration tests covering auth flow, location bucketing, rate limiting, blocks, full match flow (including WebSocket delivery and DB persistence), and the accept/decline lifecycle. All pass in ~62s against the live stack.

The autouse `clean_state` fixture in `tests/conftest.py` truncates the four tables and flushes Redis between tests, so it must point at a dev DB you're willing to wipe.

---

## Project layout

```
app/                 — FastAPI application
  main.py            — app, lifespan, all HTTP + WS routes
  auth.py            — JWT issuance + bcrypt password hashing
  match_engine.py    — the three background loops + match persistence
  geo_cluster.py     — H3 bucketing, presence hash management
  ws_manager.py      — WS connection registry + Redis pub/sub fan-out
  music_provider.py  — Spotify + Apple Music → UnifiedTrack abstraction
  spotify_oauth.py   — PKCE flow + exp-backoff token refresh
  crypto.py          — AES-256-GCM token vault (versioned DEK)
  blocks.py          — RedisBloom + Postgres block check
  rate_limiter.py    — Lua-script distributed token bucket
  stream.py          — SSE fallback endpoint
  observability.py   — structlog + Prometheus metrics
  models.py          — SQLAlchemy ORM
  schemas.py         — Pydantic DTOs + UnifiedTrack
  geo.py             — privacy-preserving location jitter (separate from geo_cluster)
  state.py           — module-level singletons (redis_client, session_factory)
  dependencies.py    — get_db FastAPI dependency
alembic/             — async-mode migrations
tests/               — integration tests against the live stack
docker-compose.yml   — postgres + redis-stack + api (hot reload)
```

For deeper architecture notes (Redis key schema, invariants, env vars, what to never change), see [CLAUDE.md](../CLAUDE.md) in the workspace root.

---

## Status

- ✅ HANDOFFv1.2 backend roadmap fully shipped
- ✅ 13/13 integration tests green
- 🔜 Mobile client integration, production deploy hardening, real-traffic load testing
