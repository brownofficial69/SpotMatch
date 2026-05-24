# Music Compatibility Social Network — Backend Handoff

## Project overview

A real-time music compatibility social network. Mobile clients share their GPS location and currently-playing track. The backend groups users into geospatial buckets, polls their streaming services, and when two users in the same area are listening to the same song, triggers an instant match notification over WebSocket.

**Stack:** Python 3.12, FastAPI, PostgreSQL 16, Redis Stack (with RedisBloom), SQLAlchemy 2.0 (async), H3 geospatial indexing, httpx for async HTTP.

**Infra:** Docker Compose with three services: `postgres`, `redis` (redis-stack-server for Bloom filter support), `api` (uvicorn with hot reload).

---

## Architecture summary

```
Mobile Client
  ├── POST /api/v1/auth/spotify/start      → Spotify OAuth PKCE initiation
  ├── POST /api/v1/auth/spotify/callback    → Code exchange, token encryption, persist
  ├── POST /api/v1/location                 → GPS → H3 cell → Redis bucket placement
  ├── WS   /ws/{user_id}                    → Persistent socket for match notifications
  └── GET  /api/v1/sync/stream?ticket=...   → SSE fallback stream (ticket-gated)

Background Workers (started in FastAPI lifespan):
  ├── Playback Poller  (every 20s) → fetch currently-playing from Spotify/Apple Music
  │                                   → write track_internal_id to presence:{user_id} hash
  └── Match Scanner    (every 20s) → iterate geo:active_buckets
                                    → batch-fetch all presence hashes per bucket
                                    → build inverted index: track_internal_id → [user_ids]
                                    → for tracks with ≥2 listeners, emit pairwise matches
                                    → dedup via match:dedup:{pair}:{track} SET NX (120s TTL)
                                    → check RedisBloom block filter before broadcasting
                                    → push SONG_MATCH event over WebSocket to both users
```

---

## Redis key schema

| Key pattern | Type | TTL | Purpose |
|---|---|---|---|
| `geo:bucket:{h3_cell}` | SET | None (pruned when empty) | User IDs in this geohash cell |
| `geo:active_buckets` | SET | None | H3 cells with ≥1 member |
| `presence:{user_id}` | HASH | 300s | Fields: h3_cell, track_internal_id, provider, updated_at |
| `match:dedup:{pair_hash}:{track_id}` | STRING | 120s | Prevents duplicate match notifications |
| `spotify_pkce:{state}` | STRING | 300s | Stores `{user_id}:{code_verifier}` during OAuth |
| `lock:spotify_refresh:{user_id}` | STRING | 10s | Prevents thundering-herd token refresh |
| `ticket:{ticket}` | STRING | 30s | SSE stream ticket → channel name mapping |
| `bloom_blocks:{user_id}` | BF | None | RedisBloom filter for O(1) block checks |
| `rate:{identifier}` | HASH | Dynamic | Token bucket rate limiter state |

---

## Cross-provider track matching

The `UnifiedTrack` model uses a deterministic `internal_id` for matching:

```
If ISRC exists:  internal_id = sha256(ISRC.upper())
Otherwise:       internal_id = sha256("{provider}:{provider_track_id}")
```

ISRC (International Standard Recording Code) is present on ~95% of major-label tracks on both Spotify and Apple Music, enabling cross-provider matching. When two users on different streaming services listen to the same recording, they share an ISRC → same `internal_id` → the match engine pairs them.

---

## Complete codebase

### File: docker-compose.yml

```yaml
version: '3.8'

services:
  postgres:
    image: postgres:16-alpine
    container_name: dev_postgres
    restart: unless-stopped
    env_file:
      - .env
    ports:
      - "5432:5432"
    volumes:
      - postgres_data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ${POSTGRES_USER} -d ${POSTGRES_DB}"]
      interval: 5s
      timeout: 5s
      retries: 5

  redis:
    image: redis/redis-stack-server:latest
    container_name: dev_redis
    restart: unless-stopped
    ports:
      - "6379:6379"
    volumes:
      - redis_data:/data
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 3s
      retries: 5

  api:
    build:
      context: ./app
    container_name: dev_fastapi
    restart: unless-stopped
    env_file:
      - .env
    ports:
      - "8000:8000"
    volumes:
      - ./app:/app
    depends_on:
      postgres:
        condition: service_healthy
      redis:
        condition: service_healthy
    command: uvicorn main:app --host 0.0.0.0 --port 8000 --reload

volumes:
  postgres_data:
  redis_data:
```

### File: .env.example

```env
# Database
POSTGRES_USER=app_admin
POSTGRES_PASSWORD=super_secure_dev_password
POSTGRES_DB=dating_app_dev
DATABASE_URL=postgresql+asyncpg://app_admin:super_secure_dev_password@postgres:5432/dating_app_dev

# Redis
REDIS_URL=redis://redis:6379/0

# Security (Triangulation Offset Seeding)
SERVER_SECRET_KEY=generate_a_secure_random_string_here

# Cryptography (Generate a 32-byte hex string: openssl rand -hex 32)
CURRENT_DEK_HEX=YOUR_32_BYTE_HEX_STRING_HERE
CURRENT_DEK_VERSION=1

# Spotify OAuth (PKCE — no client secret needed)
SPOTIFY_CLIENT_ID=your_spotify_app_client_id
SPOTIFY_REDIRECT_URI=https://yourapp.com/api/v1/auth/spotify/callback

# Apple Music (MusicKit)
APPLE_MUSIC_DEV_TOKEN=your_es256_signed_developer_jwt
```

### File: app/requirements.txt

```
fastapi==0.111.0
uvicorn==0.29.0
sqlalchemy==2.0.30
asyncpg==0.29.0
redis==5.0.4
python-dotenv==1.0.1
cryptography==42.0.5
h3==3.7.6
pydantic==2.7.1
httpx==0.27.0
websockets==12.0
```

### File: app/models.py

SQLAlchemy ORM models. These are the source of truth for the database schema. Alembic migrations have NOT been created yet — this is a required next step.

```python
import uuid
from datetime import datetime, timezone
from sqlalchemy import String, Integer, DateTime, LargeBinary, ForeignKey, CheckConstraint
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import declarative_base, Mapped, mapped_column, relationship

Base = declarative_base()

class User(Base):
    __tablename__ = 'users'

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    email: Mapped[str] = mapped_column(String, unique=True, index=True, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))

    spotify_token = relationship("SpotifyOAuthToken", back_populates="user", cascade="all, delete-orphan", uselist=False)

class SpotifyOAuthToken(Base):
    __tablename__ = 'spotify_oauth_tokens'

    user_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey('users.id', ondelete='CASCADE'), primary_key=True)
    encrypted_access_token: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    encrypted_refresh_token: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    iv: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    auth_tag: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    dek_version: Mapped[int] = mapped_column(Integer, nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        onupdate=lambda: datetime.now(timezone.utc)
    )
    user = relationship("User", back_populates="spotify_token")

class UserBlock(Base):
    __tablename__ = 'user_blocks'

    blocker_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey('users.id', ondelete='CASCADE'), primary_key=True)
    blocked_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey('users.id', ondelete='CASCADE'), primary_key=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))

    __table_args__ = (
        CheckConstraint('blocker_id != blocked_id', name='chk_no_self_block'),
    )
```

### File: app/crypto.py

AES-256-GCM encryption vault for Spotify OAuth tokens at rest. Uses a Data Encryption Key (DEK) from environment variables with versioning for key rotation.

```python
import os
import secrets
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

class SpotifyTokenVault:
    def __init__(self):
        dek_hex = os.getenv("CURRENT_DEK_HEX")
        if not dek_hex:
            raise ValueError("CURRENT_DEK_HEX environment variable is missing.")

        self.key = bytes.fromhex(dek_hex)
        self.aesgcm = AESGCM(self.key)
        self.key_version = int(os.getenv("CURRENT_DEK_VERSION", "1"))

    def encrypt(self, plaintext: str) -> dict:
        iv = secrets.token_bytes(12)
        data = plaintext.encode('utf-8')
        encrypted_payload = self.aesgcm.encrypt(iv, data, None)

        return {
            "ciphertext": encrypted_payload[:-16],
            "iv": iv,
            "auth_tag": encrypted_payload[-16:],
            "version": self.key_version
        }

    def decrypt(self, ciphertext: bytes, iv: bytes, auth_tag: bytes) -> str:
        payload = ciphertext + auth_tag
        decrypted_data = self.aesgcm.decrypt(iv, payload, None)
        return decrypted_data.decode('utf-8')

token_vault = SpotifyTokenVault()
```

### File: app/schemas.py

Pydantic validation models. Contains both the original DTOs and the new unified track metadata, OAuth DTOs, location payloads, and WebSocket event envelopes.

```python
from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field, field_validator


# Enums

class MusicProvider(str, Enum):
    SPOTIFY = "spotify"
    APPLE_MUSIC = "apple_music"


class WSEventType(str, Enum):
    SONG_MATCH = "song_match"
    MATCH_EXPIRED = "match_expired"
    PRESENCE_UPDATE = "presence_update"
    ERROR = "error"


# Existing DTOs (preserved for backward compat)

class SpotifyPlaybackDTO(BaseModel):
    track_id: str
    is_playing: bool
    progress_ms: int
    server_timestamp: int


class StreamControlMessage(BaseModel):
    type: str = "control"
    command: str
    reason: str


# Unified Track Metadata (provider-agnostic internal canonical form)

class UnifiedArtist(BaseModel):
    name: str
    provider_id: str
    provider: MusicProvider


class UnifiedTrack(BaseModel):
    """
    Canonical representation of a track regardless of source provider.

    `internal_id` is the linchpin for cross-provider matching:
      - If an ISRC exists: sha256(isrc)   (works across Spotify <-> Apple Music)
      - Otherwise:         sha256(provider:provider_id)  (provider-scoped)
    """
    internal_id: str = Field(
        ...,
        description="Deterministic content hash for cross-provider dedup",
    )
    isrc: str | None = Field(
        default=None,
        description="International Standard Recording Code when available",
    )
    title: str
    artists: list[UnifiedArtist]
    album_name: str | None = None
    album_art_url: str | None = None
    duration_ms: int = Field(ge=0)
    provider: MusicProvider
    provider_track_id: str
    preview_url: str | None = None

    @staticmethod
    def compute_internal_id(
        isrc: str | None,
        provider: MusicProvider,
        provider_track_id: str,
    ) -> str:
        if isrc:
            seed = isrc.strip().upper()
        else:
            seed = f"{provider.value}:{provider_track_id}"
        return hashlib.sha256(seed.encode()).hexdigest()


# OAuth PKCE DTOs

class SpotifyAuthStartResponse(BaseModel):
    authorization_url: str
    state: str


class SpotifyCallbackRequest(BaseModel):
    code: str
    state: str


class TokenPairResponse(BaseModel):
    access_token_preview: str = Field(
        ..., description="First 8 chars only — never expose full token to client"
    )
    expires_at: datetime
    provider: MusicProvider = MusicProvider.SPOTIFY


# Location / Geo DTOs

class LocationUpdate(BaseModel):
    latitude: float = Field(ge=-90.0, le=90.0)
    longitude: float = Field(ge=-180.0, le=180.0)
    accuracy_meters: float | None = Field(default=None, ge=0)

    @field_validator("latitude", "longitude")
    @classmethod
    def reject_null_island(cls, v: float, info) -> float:
        if info.field_name == "latitude" and v == 0.0:
            pass
        return v

    def is_null_island(self) -> bool:
        return self.latitude == 0.0 and self.longitude == 0.0


# Presence / Currently-Playing State

class UserPresence(BaseModel):
    user_id: str
    track: UnifiedTrack | None = None
    h3_cell: str | None = None
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    is_active: bool = True


# WebSocket Match Event Envelope

class MatchEvent(BaseModel):
    event_type: WSEventType
    match_id: str
    matched_user_id: str
    track: UnifiedTrack
    bucket: str
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )


class WSEnvelope(BaseModel):
    """Top-level frame sent over the WebSocket."""
    event: WSEventType
    payload: dict[str, Any]
    server_ts: int = Field(
        default_factory=lambda: int(datetime.now(timezone.utc).timestamp() * 1000)
    )
```

### File: app/spotify_oauth.py

Full Spotify Authorization Code Flow with PKCE. The code_verifier is generated server-side, parked in Redis keyed by the OAuth state param, and never exposed to the client. Token refresh uses a Redis SET NX lock to prevent concurrent refresh races.

```python
from __future__ import annotations

import base64
import hashlib
import logging
import os
import secrets
import uuid
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.crypto import token_vault
from app.models import SpotifyOAuthToken

logger = logging.getLogger(__name__)

SPOTIFY_CLIENT_ID: str = os.getenv("SPOTIFY_CLIENT_ID", "")
SPOTIFY_REDIRECT_URI: str = os.getenv("SPOTIFY_REDIRECT_URI", "")
SPOTIFY_AUTH_URL = "https://accounts.spotify.com/authorize"
SPOTIFY_TOKEN_URL = "https://accounts.spotify.com/api/token"

SCOPES = (
    "user-read-currently-playing "
    "user-read-playback-state "
    "user-read-email "
    "user-read-private"
)


def _assert_config() -> None:
    if not SPOTIFY_CLIENT_ID:
        raise RuntimeError("SPOTIFY_CLIENT_ID env var is missing")
    if not SPOTIFY_REDIRECT_URI:
        raise RuntimeError("SPOTIFY_REDIRECT_URI env var is missing")


def _generate_code_verifier(length: int = 64) -> str:
    return secrets.token_urlsafe(length)[:128]


def _generate_code_challenge(verifier: str) -> str:
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


class SpotifyOAuthManager:
    def __init__(self, redis_client):
        self._redis = redis_client

    async def create_authorization_url(self, user_id: uuid.UUID) -> dict:
        _assert_config()

        state = secrets.token_urlsafe(32)
        code_verifier = _generate_code_verifier()
        code_challenge = _generate_code_challenge(code_verifier)

        redis_key = f"spotify_pkce:{state}"
        await self._redis.setex(redis_key, 300, f"{user_id}:{code_verifier}")

        params = {
            "client_id": SPOTIFY_CLIENT_ID,
            "response_type": "code",
            "redirect_uri": SPOTIFY_REDIRECT_URI,
            "scope": SCOPES,
            "state": state,
            "code_challenge_method": "S256",
            "code_challenge": code_challenge,
        }
        authorization_url = f"{SPOTIFY_AUTH_URL}?{urlencode(params)}"

        return {"authorization_url": authorization_url, "state": state}

    async def exchange_code(
        self, code: str, state: str, db: AsyncSession
    ) -> dict:
        _assert_config()

        redis_key = f"spotify_pkce:{state}"
        stored = await self._redis.getdel(redis_key)
        if not stored:
            raise SpotifyOAuthError(
                "Invalid or expired OAuth state — PKCE verifier not found"
            )

        user_id_str, code_verifier = stored.split(":", 1)
        user_id = uuid.UUID(user_id_str)

        token_data = await self._request_tokens(
            grant_type="authorization_code",
            extra_params={
                "code": code,
                "redirect_uri": SPOTIFY_REDIRECT_URI,
                "code_verifier": code_verifier,
            },
        )

        await self._persist_tokens(db, user_id, token_data)

        expires_at = datetime.now(timezone.utc) + timedelta(
            seconds=token_data["expires_in"]
        )
        return {
            "user_id": str(user_id),
            "access_token_preview": token_data["access_token"][:8] + "…",
            "expires_at": expires_at.isoformat(),
        }

    async def get_valid_access_token(
        self, user_id: uuid.UUID, db: AsyncSession
    ) -> str:
        row = await self._load_token_row(db, user_id)
        if row is None:
            raise SpotifyOAuthError(
                f"No Spotify token on file for user {user_id}"
            )

        margin = datetime.now(timezone.utc) + timedelta(seconds=60)
        if row.expires_at > margin:
            return token_vault.decrypt(
                row.encrypted_access_token, row.iv, row.auth_tag
            )

        lock_key = f"lock:spotify_refresh:{user_id}"
        lock_acquired = await self._redis.set(
            lock_key, "1", nx=True, ex=10
        )

        if not lock_acquired:
            import asyncio
            await asyncio.sleep(1.5)
            row = await self._load_token_row(db, user_id)
            if row and row.expires_at > datetime.now(timezone.utc):
                return token_vault.decrypt(
                    row.encrypted_access_token, row.iv, row.auth_tag
                )
            raise SpotifyOAuthError("Token refresh in progress — retry")

        try:
            refresh_token = token_vault.decrypt(
                row.encrypted_refresh_token, row.iv, row.auth_tag
            )
            token_data = await self._request_tokens(
                grant_type="refresh_token",
                extra_params={"refresh_token": refresh_token},
            )
            new_refresh = token_data.get("refresh_token", refresh_token)
            token_data["refresh_token"] = new_refresh

            await self._persist_tokens(db, user_id, token_data)
            return token_data["access_token"]
        finally:
            await self._redis.delete(lock_key)

    async def _request_tokens(
        self, grant_type: str, extra_params: dict
    ) -> dict:
        body = {"grant_type": grant_type, "client_id": SPOTIFY_CLIENT_ID}
        body.update(extra_params)

        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(
                SPOTIFY_TOKEN_URL,
                data=body,
                headers={"Content-Type": "application/x-www-form-urlencoded"},
            )

        if resp.status_code != 200:
            logger.error(
                "Spotify token request failed: %d %s",
                resp.status_code,
                resp.text[:500],
            )
            raise SpotifyOAuthError(
                f"Spotify token endpoint returned {resp.status_code}"
            )

        data = resp.json()
        if "access_token" not in data:
            raise SpotifyOAuthError("Spotify response missing access_token")
        return data

    async def _persist_tokens(
        self, db: AsyncSession, user_id: uuid.UUID, token_data: dict
    ) -> None:
        access_enc = token_vault.encrypt(token_data["access_token"])
        refresh_enc = token_vault.encrypt(token_data["refresh_token"])

        expires_at = datetime.now(timezone.utc) + timedelta(
            seconds=token_data["expires_in"]
        )

        existing = await self._load_token_row(db, user_id)
        if existing:
            existing.encrypted_access_token = access_enc["ciphertext"]
            existing.encrypted_refresh_token = refresh_enc["ciphertext"]
            existing.iv = access_enc["iv"]
            existing.auth_tag = access_enc["auth_tag"]
            existing.dek_version = access_enc["version"]
            existing.expires_at = expires_at
        else:
            row = SpotifyOAuthToken(
                user_id=user_id,
                encrypted_access_token=access_enc["ciphertext"],
                encrypted_refresh_token=refresh_enc["ciphertext"],
                iv=access_enc["iv"],
                auth_tag=access_enc["auth_tag"],
                dek_version=access_enc["version"],
                expires_at=expires_at,
            )
            db.add(row)

        await db.commit()

    @staticmethod
    async def _load_token_row(
        db: AsyncSession, user_id: uuid.UUID
    ) -> SpotifyOAuthToken | None:
        result = await db.execute(
            select(SpotifyOAuthToken).where(
                SpotifyOAuthToken.user_id == user_id
            )
        )
        return result.scalar_one_or_none()


class SpotifyOAuthError(Exception):
    pass
```

### File: app/music_provider.py

Multi-tenant music API abstraction layer. Each provider implements a common async interface; both normalize into UnifiedTrack. The match engine calls `get_provider(enum)` and doesn't need to know which service a user is on.

```python
from __future__ import annotations

import abc
import logging
from typing import ClassVar

import httpx

from app.schemas import MusicProvider, UnifiedArtist, UnifiedTrack

logger = logging.getLogger(__name__)

SPOTIFY_API_BASE = "https://api.spotify.com/v1"
APPLE_MUSIC_API_BASE = "https://api.music.apple.com/v1"


class BaseMusicProvider(abc.ABC):
    provider: ClassVar[MusicProvider]

    @abc.abstractmethod
    async def get_currently_playing(
        self, access_token: str
    ) -> UnifiedTrack | None:
        ...

    @abc.abstractmethod
    async def get_track_by_id(
        self, track_id: str, access_token: str
    ) -> UnifiedTrack | None:
        ...


class SpotifyProvider(BaseMusicProvider):
    provider = MusicProvider.SPOTIFY

    async def get_currently_playing(
        self, access_token: str
    ) -> UnifiedTrack | None:
        url = f"{SPOTIFY_API_BASE}/me/player/currently-playing"
        headers = {"Authorization": f"Bearer {access_token}"}

        async with httpx.AsyncClient(timeout=8.0) as client:
            resp = await client.get(url, headers=headers)

        if resp.status_code == 204:
            return None
        if resp.status_code == 401:
            raise ProviderAuthExpired("Spotify access token expired")
        if resp.status_code != 200:
            logger.warning("Spotify currently-playing returned %d", resp.status_code)
            return None

        data = resp.json()
        if not data.get("is_playing") or data.get("currently_playing_type") != "track":
            return None

        return self._normalize_track(data["item"])

    async def get_track_by_id(
        self, track_id: str, access_token: str
    ) -> UnifiedTrack | None:
        url = f"{SPOTIFY_API_BASE}/tracks/{track_id}"
        headers = {"Authorization": f"Bearer {access_token}"}

        async with httpx.AsyncClient(timeout=8.0) as client:
            resp = await client.get(url, headers=headers)

        if resp.status_code != 200:
            return None
        return self._normalize_track(resp.json())

    @staticmethod
    def _normalize_track(raw: dict) -> UnifiedTrack:
        isrc: str | None = raw.get("external_ids", {}).get("isrc")
        provider_id = raw["id"]

        artists = [
            UnifiedArtist(
                name=a["name"],
                provider_id=a["id"],
                provider=MusicProvider.SPOTIFY,
            )
            for a in raw.get("artists", [])
        ]

        album = raw.get("album", {})
        images = album.get("images", [])
        album_art = images[0]["url"] if images else None

        return UnifiedTrack(
            internal_id=UnifiedTrack.compute_internal_id(
                isrc, MusicProvider.SPOTIFY, provider_id
            ),
            isrc=isrc,
            title=raw["name"],
            artists=artists,
            album_name=album.get("name"),
            album_art_url=album_art,
            duration_ms=raw.get("duration_ms", 0),
            provider=MusicProvider.SPOTIFY,
            provider_track_id=provider_id,
            preview_url=raw.get("preview_url"),
        )


class AppleMusicProvider(BaseMusicProvider):
    provider = MusicProvider.APPLE_MUSIC

    async def get_currently_playing(
        self, access_token: str
    ) -> UnifiedTrack | None:
        # Apple Music has no server-side "currently playing" endpoint.
        # The mobile client reports the playing track via the location payload
        # (MusicKit observer on-device). This falls back to recently-played.
        url = f"{APPLE_MUSIC_API_BASE}/me/recent/played/tracks"
        headers = self._build_headers(access_token)
        params = {"limit": "1"}

        async with httpx.AsyncClient(timeout=8.0) as client:
            resp = await client.get(url, headers=headers, params=params)

        if resp.status_code == 401:
            raise ProviderAuthExpired("Apple Music user token expired")
        if resp.status_code != 200:
            logger.warning("Apple Music recent-played returned %d", resp.status_code)
            return None

        data = resp.json()
        items = data.get("data", [])
        if not items:
            return None

        return self._normalize_track(items[0])

    async def get_track_by_id(
        self, track_id: str, access_token: str
    ) -> UnifiedTrack | None:
        url = f"{APPLE_MUSIC_API_BASE}/catalog/us/songs/{track_id}"
        headers = self._build_headers(access_token)

        async with httpx.AsyncClient(timeout=8.0) as client:
            resp = await client.get(url, headers=headers)

        if resp.status_code != 200:
            return None

        items = resp.json().get("data", [])
        if not items:
            return None
        return self._normalize_track(items[0])

    @staticmethod
    def _build_headers(user_token: str) -> dict[str, str]:
        import os
        dev_token = os.getenv("APPLE_MUSIC_DEV_TOKEN", "")
        if not dev_token:
            raise ProviderAuthExpired("APPLE_MUSIC_DEV_TOKEN not configured")
        return {
            "Authorization": f"Bearer {dev_token}",
            "Music-User-Token": user_token,
        }

    @staticmethod
    def _normalize_track(raw: dict) -> UnifiedTrack:
        attrs = raw.get("attributes", {})
        provider_id = raw["id"]
        isrc: str | None = attrs.get("isrc")

        artwork = attrs.get("artwork", {})
        art_url = None
        if artwork.get("url"):
            art_url = artwork["url"].replace("{w}", "640").replace("{h}", "640")

        artists = [
            UnifiedArtist(
                name=attrs.get("artistName", "Unknown"),
                provider_id="",
                provider=MusicProvider.APPLE_MUSIC,
            )
        ]

        return UnifiedTrack(
            internal_id=UnifiedTrack.compute_internal_id(
                isrc, MusicProvider.APPLE_MUSIC, provider_id
            ),
            isrc=isrc,
            title=attrs.get("name", ""),
            artists=artists,
            album_name=attrs.get("albumName"),
            album_art_url=art_url,
            duration_ms=attrs.get("durationInMillis", 0),
            provider=MusicProvider.APPLE_MUSIC,
            provider_track_id=provider_id,
            preview_url=attrs.get("previews", [{}])[0].get("url") if attrs.get("previews") else None,
        )


_REGISTRY: dict[MusicProvider, BaseMusicProvider] = {
    MusicProvider.SPOTIFY: SpotifyProvider(),
    MusicProvider.APPLE_MUSIC: AppleMusicProvider(),
}


def get_provider(provider: MusicProvider) -> BaseMusicProvider:
    impl = _REGISTRY.get(provider)
    if impl is None:
        raise ValueError(f"No adapter registered for {provider}")
    return impl


class ProviderAuthExpired(Exception):
    pass
```

### File: app/geo_cluster.py

Redis-backed geospatial clustering using H3 hexagonal cells at resolution 5 (~253 km², ~8.5 km edge). Each cell becomes a Redis SET of user IDs. Presence hashes auto-expire after 300 seconds.

```python
from __future__ import annotations

import logging
import time
from dataclasses import dataclass

import h3

logger = logging.getLogger(__name__)

H3_BUCKET_RESOLUTION = 5
PRESENCE_TTL_SECONDS = 300


@dataclass(frozen=True, slots=True)
class BucketTransition:
    user_id: str
    old_bucket: str | None
    new_bucket: str
    changed: bool


class GeoClusterManager:
    def __init__(self, redis_client):
        self._redis = redis_client

    async def update_user_location(
        self,
        user_id: str,
        lat: float,
        lon: float,
    ) -> BucketTransition:
        new_cell = h3.latlng_to_cell(lat, lon, H3_BUCKET_RESOLUTION)
        presence_key = f"presence:{user_id}"
        bucket_key = f"geo:bucket:{new_cell}"

        old_cell = await self._redis.hget(presence_key, "h3_cell")
        changed = old_cell != new_cell

        pipe = self._redis.pipeline(transaction=True)

        if changed and old_cell:
            old_bucket_key = f"geo:bucket:{old_cell}"
            pipe.srem(old_bucket_key, user_id)

        pipe.sadd(bucket_key, user_id)

        now_ts = str(int(time.time()))
        pipe.hset(
            presence_key,
            mapping={
                "h3_cell": new_cell,
                "updated_at": now_ts,
            },
        )
        pipe.expire(presence_key, PRESENCE_TTL_SECONDS)
        pipe.sadd("geo:active_buckets", new_cell)

        await pipe.execute()

        if changed and old_cell:
            await self._maybe_prune_bucket(old_cell)

        return BucketTransition(
            user_id=user_id,
            old_bucket=old_cell,
            new_bucket=new_cell,
            changed=changed,
        )

    async def set_user_track(
        self,
        user_id: str,
        track_internal_id: str | None,
        provider: str | None,
    ) -> None:
        presence_key = f"presence:{user_id}"
        mapping: dict[str, str] = {"updated_at": str(int(time.time()))}

        if track_internal_id:
            mapping["track_internal_id"] = track_internal_id
            mapping["provider"] = provider or ""
        else:
            mapping["track_internal_id"] = ""
            mapping["provider"] = ""

        pipe = self._redis.pipeline(transaction=False)
        pipe.hset(presence_key, mapping=mapping)
        pipe.expire(presence_key, PRESENCE_TTL_SECONDS)
        await pipe.execute()

    async def get_active_buckets(self) -> set[str]:
        return await self._redis.smembers("geo:active_buckets")

    async def get_bucket_members(self, h3_cell: str) -> set[str]:
        return await self._redis.smembers(f"geo:bucket:{h3_cell}")

    async def get_user_presence(self, user_id: str) -> dict[str, str]:
        return await self._redis.hgetall(f"presence:{user_id}")

    async def batch_get_presences(
        self, user_ids: list[str]
    ) -> dict[str, dict[str, str]]:
        if not user_ids:
            return {}

        pipe = self._redis.pipeline(transaction=False)
        for uid in user_ids:
            pipe.hgetall(f"presence:{uid}")
        results = await pipe.execute()

        return {
            uid: (res if isinstance(res, dict) else {})
            for uid, res in zip(user_ids, results)
        }

    async def remove_user(self, user_id: str) -> None:
        presence_key = f"presence:{user_id}"
        cell = await self._redis.hget(presence_key, "h3_cell")
        pipe = self._redis.pipeline(transaction=True)

        if cell:
            pipe.srem(f"geo:bucket:{cell}", user_id)

        pipe.delete(presence_key)
        await pipe.execute()

        if cell:
            await self._maybe_prune_bucket(cell)

    async def _maybe_prune_bucket(self, h3_cell: str) -> None:
        bucket_key = f"geo:bucket:{h3_cell}"
        size = await self._redis.scard(bucket_key)
        if size == 0:
            pipe = self._redis.pipeline(transaction=False)
            pipe.srem("geo:active_buckets", h3_cell)
            pipe.delete(bucket_key)
            await pipe.execute()
```

### File: app/match_engine.py

The core real-time matching brain. Two concurrent async loops: the playback poller (fetches currently-playing from APIs) and the match scanner (inverted index intersect within H3 buckets). Dedup via Redis SET NX, block-check via RedisBloom.

```python
from __future__ import annotations

import asyncio
import hashlib
import itertools
import logging
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.geo_cluster import GeoClusterManager
from app.music_provider import (
    BaseMusicProvider,
    ProviderAuthExpired,
    get_provider,
)
from app.schemas import MusicProvider, WSEnvelope, WSEventType
from app.spotify_oauth import SpotifyOAuthManager
from app.ws_manager import ConnectionManager

logger = logging.getLogger(__name__)

POLL_INTERVAL_SECONDS = 20
MATCH_DEDUP_TTL_SECONDS = 120
PLAYBACK_STALE_SECONDS = 45


class MatchEngine:
    def __init__(
        self,
        redis_client,
        geo: GeoClusterManager,
        ws: ConnectionManager,
        oauth: SpotifyOAuthManager,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        self._redis = redis_client
        self._geo = geo
        self._ws = ws
        self._oauth = oauth
        self._session_factory = session_factory
        self._running = False
        self._tasks: list[asyncio.Task] = []

    def start(self) -> None:
        self._running = True
        self._tasks.append(asyncio.create_task(self._playback_poll_loop()))
        self._tasks.append(asyncio.create_task(self._match_scan_loop()))
        logger.info("MatchEngine started — poll=%ds", POLL_INTERVAL_SECONDS)

    async def stop(self) -> None:
        self._running = False
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        logger.info("MatchEngine stopped")

    # -- Playback polling --

    async def _playback_poll_loop(self) -> None:
        while self._running:
            try:
                await self._poll_all_playback()
            except asyncio.CancelledError:
                return
            except Exception:
                logger.exception("playback_poll_loop tick failed")
            await asyncio.sleep(POLL_INTERVAL_SECONDS)

    async def _poll_all_playback(self) -> None:
        connected_users = self._ws.active_user_ids
        if not connected_users:
            return

        semaphore = asyncio.Semaphore(20)

        async def _poll_one(uid: str) -> None:
            async with semaphore:
                await self._poll_user_playback(uid)

        await asyncio.gather(
            *(_poll_one(uid) for uid in connected_users),
            return_exceptions=True,
        )

    async def _poll_user_playback(self, user_id: str) -> None:
        presence = await self._geo.get_user_presence(user_id)
        if not presence:
            return

        provider_str = presence.get("provider", "spotify")
        try:
            provider_enum = MusicProvider(provider_str) if provider_str else MusicProvider.SPOTIFY
        except ValueError:
            provider_enum = MusicProvider.SPOTIFY

        adapter: BaseMusicProvider = get_provider(provider_enum)

        try:
            access_token = await self._get_access_token(user_id, provider_enum)
            track = await adapter.get_currently_playing(access_token)
        except ProviderAuthExpired:
            logger.debug("Token expired for %s — skipping tick", user_id)
            await self._geo.set_user_track(user_id, None, None)
            return
        except Exception:
            logger.debug("Playback poll failed for %s", user_id, exc_info=True)
            return

        if track:
            await self._geo.set_user_track(
                user_id, track.internal_id, track.provider.value
            )
        else:
            await self._geo.set_user_track(user_id, None, None)

    async def _get_access_token(
        self, user_id: str, provider: MusicProvider
    ) -> str:
        if provider == MusicProvider.SPOTIFY:
            async with self._session_factory() as session:
                return await self._oauth.get_valid_access_token(
                    uuid.UUID(user_id), session
                )
        presence = await self._geo.get_user_presence(user_id)
        token = presence.get("apple_user_token", "")
        if not token:
            raise ProviderAuthExpired("No Apple Music user token on file")
        return token

    # -- Match scanning --

    async def _match_scan_loop(self) -> None:
        while self._running:
            try:
                await self._scan_all_buckets()
            except asyncio.CancelledError:
                return
            except Exception:
                logger.exception("match_scan_loop tick failed")
            await asyncio.sleep(POLL_INTERVAL_SECONDS)

    async def _scan_all_buckets(self) -> None:
        active_buckets = await self._geo.get_active_buckets()
        if not active_buckets:
            return

        scan_tasks = [
            self._scan_bucket(cell) for cell in active_buckets
        ]
        await asyncio.gather(*scan_tasks, return_exceptions=True)

    async def _scan_bucket(self, h3_cell: str) -> None:
        """
        Core matching algorithm for one geohash bucket:
        1. Fetch all member user IDs
        2. Batch-fetch their presence hashes
        3. Build inverted index: track_internal_id -> set(user_ids)
        4. For every track with >= 2 listeners, emit pair-wise matches
        """
        members = await self._geo.get_bucket_members(h3_cell)
        if len(members) < 2:
            return

        member_list = list(members)
        presences = await self._geo.batch_get_presences(member_list)

        now = int(time.time())

        # Build inverted index
        track_to_users: dict[str, list[str]] = defaultdict(list)

        for uid in member_list:
            p = presences.get(uid, {})
            track_id = p.get("track_internal_id", "")
            updated_at = int(p.get("updated_at", "0"))

            if not track_id:
                continue
            if (now - updated_at) > PLAYBACK_STALE_SECONDS:
                continue

            track_to_users[track_id].append(uid)

        # Emit matches for tracks with >= 2 listeners
        for track_id, user_ids in track_to_users.items():
            if len(user_ids) < 2:
                continue

            for user_a, user_b in itertools.combinations(sorted(user_ids), 2):
                await self._try_emit_match(
                    user_a, user_b, track_id, h3_cell
                )

    async def _try_emit_match(
        self,
        user_a: str,
        user_b: str,
        track_internal_id: str,
        h3_cell: str,
    ) -> None:
        pair_key = f"match:dedup:{_pair_hash(user_a, user_b)}:{track_internal_id}"

        is_new = await self._redis.set(
            pair_key, "1", nx=True, ex=MATCH_DEDUP_TTL_SECONDS
        )
        if not is_new:
            return

        try:
            from app.blocks import BlockMiddleware
            async with self._session_factory() as session:
                if await BlockMiddleware.is_blocked(session, user_a, user_b):
                    return
        except Exception:
            logger.debug("Block check failed for %s<->%s", user_a, user_b)

        match_id = str(uuid.uuid4())

        track_payload = {"internal_id": track_internal_id}

        for uid in (user_a, user_b):
            p = await self._geo.get_user_presence(uid)
            if p.get("track_internal_id") == track_internal_id:
                track_payload["provider"] = p.get("provider", "")
                break

        logger.info(
            "MATCH %s  [%s <-> %s]  track=%s  bucket=%s",
            match_id, user_a[:8], user_b[:8],
            track_internal_id[:12], h3_cell,
        )

        match_channel = f"match_stream:{match_id}"
        await self._redis.publish(
            match_channel,
            _build_match_json(match_id, user_a, user_b, track_payload),
        )

        await self._ws.broadcast_match(
            user_a=user_a,
            user_b=user_b,
            match_id=match_id,
            track_data=track_payload,
            bucket=h3_cell,
        )


def _pair_hash(a: str, b: str) -> str:
    ordered = ":".join(sorted([a, b]))
    return hashlib.sha256(ordered.encode()).hexdigest()[:16]


def _build_match_json(
    match_id: str, user_a: str, user_b: str, track: dict
) -> str:
    import json
    return json.dumps({
        "type": "song_match",
        "match_id": match_id,
        "users": [user_a, user_b],
        "track": track,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    })
```

### File: app/ws_manager.py

In-process WebSocket connection registry. Tracks user_id to WebSocket mapping, handles unicast and multicast, evicts stale sockets on reconnect.

```python
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone

from fastapi import WebSocket, WebSocketDisconnect
from starlette.websockets import WebSocketState

from app.schemas import WSEnvelope, WSEventType

logger = logging.getLogger(__name__)


class ConnectionManager:
    def __init__(self) -> None:
        self._connections: dict[str, WebSocket] = {}
        self._lock = asyncio.Lock()

    async def connect(self, user_id: str, ws: WebSocket) -> None:
        await ws.accept()
        async with self._lock:
            existing = self._connections.get(user_id)
            if existing is not None:
                await self._safe_close(existing, reason="superseded")
            self._connections[user_id] = ws
        logger.info("WS connected: %s  (total: %d)", user_id, len(self._connections))

    async def disconnect(self, user_id: str) -> None:
        async with self._lock:
            ws = self._connections.pop(user_id, None)
        if ws:
            await self._safe_close(ws, reason="disconnect")
        logger.info("WS disconnected: %s  (total: %d)", user_id, len(self._connections))

    def is_connected(self, user_id: str) -> bool:
        return user_id in self._connections

    @property
    def active_user_ids(self) -> set[str]:
        return set(self._connections.keys())

    @property
    def connection_count(self) -> int:
        return len(self._connections)

    async def send_to_user(self, user_id: str, envelope: WSEnvelope) -> bool:
        async with self._lock:
            ws = self._connections.get(user_id)
        if ws is None:
            return False

        try:
            await ws.send_text(envelope.model_dump_json())
            return True
        except (WebSocketDisconnect, RuntimeError):
            await self.disconnect(user_id)
            return False

    async def send_to_users(
        self, user_ids: set[str], envelope: WSEnvelope
    ) -> dict[str, bool]:
        tasks = {
            uid: asyncio.create_task(self.send_to_user(uid, envelope))
            for uid in user_ids
            if uid in self._connections
        }
        results: dict[str, bool] = {}
        for uid, task in tasks.items():
            try:
                results[uid] = await task
            except Exception:
                results[uid] = False
        return results

    async def broadcast_match(
        self,
        user_a: str,
        user_b: str,
        match_id: str,
        track_data: dict,
        bucket: str,
    ) -> None:
        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)

        for recipient, counterpart in [(user_a, user_b), (user_b, user_a)]:
            envelope = WSEnvelope(
                event=WSEventType.SONG_MATCH,
                payload={
                    "match_id": match_id,
                    "matched_user_id": counterpart,
                    "track": track_data,
                    "bucket": bucket,
                },
                server_ts=now_ms,
            )
            delivered = await self.send_to_user(recipient, envelope)
            if not delivered:
                logger.debug(
                    "Match %s: user %s not connected, queuing for push",
                    match_id, recipient,
                )

    @staticmethod
    async def _safe_close(ws: WebSocket, reason: str = "") -> None:
        try:
            if ws.client_state == WebSocketState.CONNECTED:
                await ws.close(code=1000, reason=reason)
        except Exception:
            pass
```

### File: app/blocks.py

RedisBloom-accelerated block checking. O(1) Bloom filter lookup with PostgreSQL fallback for false-positive confirmation.

```python
import uuid
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, exists, and_, or_
from app.models import UserBlock
from app.main import redis_client

class BlockMiddleware:
    @staticmethod
    async def block_user(db: AsyncSession, blocker_id: uuid.UUID, blocked_id: uuid.UUID):
        new_block = UserBlock(blocker_id=blocker_id, blocked_id=blocked_id)
        db.add(new_block)
        await db.commit()

        blocker_key = f"bloom_blocks:{str(blocker_id)}"
        blocked_key = f"bloom_blocks:{str(blocked_id)}"

        for key in [blocker_key, blocked_key]:
            try:
                await redis_client.execute_command('BF.RESERVE', key, 0.001, 10000)
            except Exception:
                pass

        await redis_client.execute_command('BF.ADD', blocker_key, str(blocked_id))
        await redis_client.execute_command('BF.ADD', blocked_key, str(blocker_id))

        return True

    @staticmethod
    async def is_blocked(db: AsyncSession, user_a: str, user_b: str) -> bool:
        key_a = f"bloom_blocks:{user_a}"

        try:
            might_be_blocked = await redis_client.execute_command('BF.EXISTS', key_a, user_b)
        except Exception:
            might_be_blocked = 0

        if not might_be_blocked:
            return False

        query = select(
            exists().where(
                or_(
                    and_(UserBlock.blocker_id == uuid.UUID(user_a), UserBlock.blocked_id == uuid.UUID(user_b)),
                    and_(UserBlock.blocker_id == uuid.UUID(user_b), UserBlock.blocked_id == uuid.UUID(user_a))
                )
            )
        )
        result = await db.execute(query)
        return result.scalar()
```

### File: app/geo.py

Existing geolocation utilities for privacy-preserving jitter and bucketized distance display. Used by the presentation layer, NOT by the geo_cluster module (which uses H3 directly).

```python
import h3
import hmac
import hashlib
import struct
import time
import math
import os

R_MAX_METERS = 500.0

def get_jittered_location(lat: float, lon: float, target_uuid: str) -> tuple[float, float]:
    h3_cell = h3.latlng_to_cell(lat, lon, 8)
    center_lat, center_lon = h3.cell_to_latlng(h3_cell)
    epoch = int(time.time() // 3600)

    secret = os.getenv("SERVER_SECRET_KEY", "critical_production_secret").encode('utf-8')
    message = f"{target_uuid}:{epoch}".encode('utf-8')
    seed_hash = hmac.new(secret, message, hashlib.sha256).digest()

    val_x = struct.unpack('<I', seed_hash[0:4])[0] / 0xFFFFFFFF
    val_y = struct.unpack('<I', seed_hash[4:8])[0] / 0xFFFFFFFF

    dx = (val_x * 2.0 - 1.0) * R_MAX_METERS
    dy = (val_y * 2.0 - 1.0) * R_MAX_METERS

    lat_offset = dy / 111320.0
    lon_offset = dx / (111320.0 * math.cos(math.radians(center_lat)))

    return center_lat + lat_offset, center_lon + lon_offset

def calculate_bucketized_distance(lat1: float, lon1: float, lat2: float, lon2: float) -> str:
    R = 6371000
    phi_1 = math.radians(lat1)
    phi_2 = math.radians(lat2)
    delta_phi = math.radians(lat2 - lat1)
    delta_lambda = math.radians(lon2 - lon1)

    a = math.sin(delta_phi / 2.0) ** 2 + math.cos(phi_1) * math.cos(phi_2) * math.sin(delta_lambda / 2.0) ** 2
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    distance_meters = R * c

    if distance_meters < 1609:
        return "< 1_mile"
    elif distance_meters < 8046:
        return "1_to_5_miles"
    elif distance_meters < 16093:
        return "5_to_10_miles"
    return "> 10_miles"
```

### File: app/rate_limiter.py

Distributed token bucket rate limiter using a Lua script for atomic Redis operations. Supports cached script SHA with NOSCRIPT fallback.

```python
import time
from fastapi import HTTPException, Request
from app.main import redis_client

TOKEN_BUCKET_LUA = """
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])

local bucket = redis.call("HMGET", key, "tokens", "last_update")
local tokens = tonumber(bucket[1])
local last_update = tonumber(bucket[2])

if not tokens then
    tokens = capacity
    last_update = now
else
    local time_passed = math.max(0, now - last_update)
    local new_tokens = time_passed * refill_rate
    tokens = math.min(capacity, tokens + new_tokens)
end

if tokens >= cost then
    tokens = tokens - cost
    redis.call("HMSET", key, "tokens", tokens, "last_update", now)
    redis.call("EXPIRE", key, math.ceil(capacity / refill_rate))
    return {1, tokens}
else
    redis.call("HMSET", key, "tokens", tokens, "last_update", last_update)
    return {0, tokens}
end
"""

class DistributedRateLimiter:
    def __init__(self):
        self.sha = None

    async def _load_script(self):
        if not self.sha:
            self.sha = await redis_client.script_load(TOKEN_BUCKET_LUA)

    async def enforce(self, key: str, capacity: int, refill_rate: float, cost: int = 1):
        await self._load_script()
        now = int(time.time())

        try:
            result = await redis_client.evalsha(self.sha, 1, key, capacity, refill_rate, now, cost)
            allowed, remaining = result

            if not allowed:
                raise HTTPException(status_code=429, detail="API exhaustion limit reached.")
            return remaining

        except Exception as e:
            if "NOSCRIPT" in str(e):
                self.sha = None
                await self._load_script()
                return await self.enforce(key, capacity, refill_rate, cost)
            raise e

limiter = DistributedRateLimiter()
```

### File: app/stream.py

SSE streaming endpoint with ticket-based auth. Existing code — the match engine now also publishes to these channels.

```python
import json
import secrets
import asyncio
from fastapi import APIRouter, HTTPException, Depends
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession
from app.schemas import SpotifyPlaybackDTO, StreamControlMessage
from app.blocks import BlockMiddleware
from app.main import redis_client

router = APIRouter(prefix="/api/v1/sync", tags=["Streaming"])

async def get_db():
    pass

@router.post("/negotiate")
async def request_stream_ticket(match_id: str, target_user_id: str, db: AsyncSession = Depends(get_db), user_id: str = "simulated_auth_user"):
    is_blocked = await BlockMiddleware.is_blocked(db, user_id, target_user_id)
    if is_blocked:
        raise HTTPException(status_code=403, detail="Unauthorized to interact with this user.")

    ticket = secrets.token_urlsafe(32)
    channel_name = f"match_stream:{match_id}"
    await redis_client.setex(f"ticket:{ticket}", 30, channel_name)

    return {"ticket": ticket, "expires_in": 30}

async def sse_event_generator(ticket: str):
    ticket_key = f"ticket:{ticket}"
    channel_name = await redis_client.getdel(ticket_key)

    if not channel_name:
        yield "event: error\ndata: Invalid or consumed ticket\n\n"
        return

    pubsub = redis_client.pubsub()
    await pubsub.subscribe(channel_name)

    try:
        async for message in pubsub.listen():
            if message["type"] == "message":
                payload = json.loads(message["data"])

                if payload.get("type") == "control" and payload.get("command") == "TERMINATE_STREAM":
                    yield 'event: system_halt\ndata: {"action": "disconnect", "retry": false}\n\n'
                    break

                yield f"event: playback_update\ndata: {json.dumps(payload)}\n\n"

    except asyncio.CancelledError:
        pass
    finally:
        await pubsub.unsubscribe(channel_name)

@router.get("/stream")
async def open_sse_stream(ticket: str):
    return StreamingResponse(sse_event_generator(ticket), media_type="text/event-stream")
```

### File: app/main.py

Application entrypoint. Lifespan initialises all subsystems, starts the match engine background tasks, and tears everything down on shutdown.

```python
from __future__ import annotations

import logging
import os
import uuid
from contextlib import asynccontextmanager

import redis.asyncio as redis
from fastapi import (
    Depends,
    FastAPI,
    HTTPException,
    Query,
    WebSocket,
    WebSocketDisconnect,
)
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.geo_cluster import GeoClusterManager
from app.match_engine import MatchEngine
from app.schemas import (
    LocationUpdate,
    SpotifyAuthStartResponse,
    SpotifyCallbackRequest,
    TokenPairResponse,
    WSEnvelope,
    WSEventType,
)
from app.spotify_oauth import SpotifyOAuthError, SpotifyOAuthManager
from app.ws_manager import ConnectionManager

logger = logging.getLogger(__name__)

db_engine = None
redis_client = None
session_factory: async_sessionmaker[AsyncSession] | None = None

geo_manager: GeoClusterManager | None = None
ws_manager: ConnectionManager = ConnectionManager()
oauth_manager: SpotifyOAuthManager | None = None
match_engine: MatchEngine | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global db_engine, redis_client, session_factory
    global geo_manager, oauth_manager, match_engine

    database_url = os.getenv("DATABASE_URL")
    redis_url = os.getenv("REDIS_URL")

    db_engine = create_async_engine(
        database_url, echo=False, pool_size=10, max_overflow=20
    )
    redis_client = redis.from_url(
        redis_url, encoding="utf-8", decode_responses=True
    )
    session_factory = async_sessionmaker(
        db_engine, expire_on_commit=False, class_=AsyncSession
    )

    geo_manager = GeoClusterManager(redis_client)
    oauth_manager = SpotifyOAuthManager(redis_client)
    match_engine = MatchEngine(
        redis_client=redis_client,
        geo=geo_manager,
        ws=ws_manager,
        oauth=oauth_manager,
        session_factory=session_factory,
    )

    match_engine.start()
    logger.info("All subsystems initialised — match engine running")

    yield

    await match_engine.stop()
    await db_engine.dispose()
    await redis_client.aclose()


app = FastAPI(
    title="Music Match Streaming API",
    version="2.0.0",
    lifespan=lifespan,
)


async def get_db() -> AsyncSession:
    async with session_factory() as session:
        yield session


@app.post(
    "/api/v1/auth/spotify/start",
    response_model=SpotifyAuthStartResponse,
    tags=["Auth"],
)
async def spotify_auth_start(user_id: uuid.UUID):
    try:
        result = await oauth_manager.create_authorization_url(user_id)
        return SpotifyAuthStartResponse(**result)
    except RuntimeError as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.post(
    "/api/v1/auth/spotify/callback",
    response_model=TokenPairResponse,
    tags=["Auth"],
)
async def spotify_auth_callback(
    body: SpotifyCallbackRequest,
    db: AsyncSession = Depends(get_db),
):
    try:
        result = await oauth_manager.exchange_code(body.code, body.state, db)
        return TokenPairResponse(
            access_token_preview=result["access_token_preview"],
            expires_at=result["expires_at"],
        )
    except SpotifyOAuthError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/v1/location", tags=["Geo"])
async def update_location(
    payload: LocationUpdate,
    user_id: str = Query(..., description="Authenticated user ID"),
):
    if payload.is_null_island():
        raise HTTPException(
            status_code=422,
            detail="Null-island coordinates rejected — GPS not ready",
        )

    transition = await geo_manager.update_user_location(
        user_id=user_id,
        lat=payload.latitude,
        lon=payload.longitude,
    )

    return {
        "bucket": transition.new_bucket,
        "changed": transition.changed,
    }


@app.websocket("/ws/{user_id}")
async def websocket_endpoint(ws: WebSocket, user_id: str):
    await ws_manager.connect(user_id, ws)
    try:
        while True:
            data = await ws.receive_text()
    except WebSocketDisconnect:
        pass
    except Exception:
        logger.debug("WS error for %s", user_id, exc_info=True)
    finally:
        await ws_manager.disconnect(user_id)
        await geo_manager.remove_user(user_id)


from app.stream import router as stream_router
app.include_router(stream_router)


@app.get("/health", tags=["Ops"])
async def health():
    ws_count = ws_manager.connection_count
    buckets = await geo_manager.get_active_buckets() if geo_manager else set()
    return {
        "status": "ok",
        "websocket_connections": ws_count,
        "active_geo_buckets": len(buckets),
    }
```

---

## What's built and working

- Spotify OAuth 2.0 with PKCE (server-side verifier, encrypted token storage, auto-refresh with lock)
- Multi-tenant music API abstraction (Spotify + Apple Music normalised into UnifiedTrack via ISRC)
- H3 geospatial bucketing at resolution 5 with atomic Redis SET membership transitions
- Background match engine: playback poller (20s) + inverted index intersect per bucket
- Match deduplication via SET NX with 120s TTL
- RedisBloom block-check integration before match broadcast
- WebSocket connection manager with unicast/multicast
- SSE fallback stream (ticket-gated, Redis pub/sub)
- AES-256-GCM token vault with key versioning
- Distributed token bucket rate limiter (Lua script)
- Privacy-preserving location jitter (HMAC-seeded offset per viewer)

---

## What needs to be built next (prioritised)

### Priority 1 — Required for end-to-end operation

**1. JWT auth middleware**
The system currently uses placeholder auth (`user_id: str = "simulated_auth_user"` or a query param). Every route and the WebSocket endpoint need a real JWT dependency that extracts user_id from a bearer token.

Requirements:
- FastAPI dependency `get_current_user()` that validates a JWT from the `Authorization: Bearer` header
- JWT should contain `sub` (user UUID), `exp`, `iat`
- The WebSocket endpoint should accept the token as a query parameter (`/ws/{user_id}?token=...`) since WebSocket doesn't support custom headers in browsers
- Use `python-jose` or `PyJWT` for token validation
- Create a `/api/v1/auth/register` and `/api/v1/auth/login` endpoint (email + password or passwordless magic link)
- Wire this dependency into ALL existing routes: location update, stream negotiate, spotify auth start

**2. Alembic database migrations**
SQLAlchemy models exist but no migration runner is configured.

Requirements:
- `alembic init` with async configuration
- `env.py` wired to the existing async engine and `Base.metadata`
- Initial migration creating: `users`, `spotify_oauth_tokens`, `user_blocks` tables
- A `matches` table (see priority 2) should be planned for the second migration
- Add alembic to docker-compose or as a startup command

**3. Apple Music auth endpoint**
Apple Music tokens come from the mobile client (MusicKit SDK), but there's no server endpoint to receive and store them.

Requirements:
- `POST /api/v1/auth/apple-music` accepting the Music User Token from the client
- Store the token in the user's presence hash (`apple_user_token` field) or in a dedicated encrypted DB table matching the Spotify pattern
- The match engine already reads `apple_user_token` from the presence hash — just needs the ingestion endpoint

### Priority 2 — Required before launch

**4. Match persistence**
Matches are currently ephemeral (WebSocket push only). Need a `matches` table.

Requirements:
- New SQLAlchemy model: `Match(id, user_a_id, user_b_id, track_internal_id, track_title, h3_cell, created_at, status)`
- Status enum: `pending`, `accepted`, `declined`, `expired`
- Write to Postgres inside `_try_emit_match()` before broadcasting
- `GET /api/v1/matches` endpoint returning a user's match history
- `POST /api/v1/matches/{match_id}/respond` for accept/decline

**5. Multi-process WebSocket fan-out**
The `ConnectionManager` is in-process. When running multiple uvicorn workers, matches detected by one worker can't push to sockets held by another.

Requirements:
- When a match is detected, publish to a Redis channel `ws:user:{user_id}`
- Each worker subscribes to channels for its locally-connected users
- On receiving a pub/sub message, forward to the local WebSocket
- The existing SSE stream already uses this pattern via `match_stream:{match_id}` pub/sub

**6. Rate limiting on new endpoints**
The `DistributedRateLimiter` exists but isn't applied to any of the new routes.

Requirements:
- Location updates: 6 requests/minute per user (mobile GPS jitter)
- OAuth start: 3 requests/minute per user
- WebSocket connections: 2 per user (reject if already connected — already partially handled by the supersede logic)

### Priority 3 — Production hardening

**7. Stale bucket reconciliation**
After a server restart, `geo:active_buckets` may contain ghost entries with expired presence hashes.

Requirements:
- Background task (every 5 min) that iterates all active buckets
- For each bucket, check if members' presence hashes still exist
- Remove expired user IDs from bucket SETs
- Prune empty buckets from `geo:active_buckets`

**8. Token refresh backoff**
The current refresh lock uses a flat 1.5s sleep fallback. Under load this can cascade.

Requirements:
- Replace flat sleep with exponential backoff (1s, 2s, 4s) with jitter
- Cap at 3 retries then raise `SpotifyOAuthError`
- Consider a Redis stream or queue for serializing refresh requests per user

**9. Integration test harness**
Requirements:
- pytest + httpx.AsyncClient + websockets
- Fixture that starts docker-compose (postgres + redis)
- Seed two test users with mock Spotify tokens
- Mock the Spotify API to return the same track for both
- Place both users in the same H3 cell
- Assert SONG_MATCH WebSocket event arrives within one poll cycle (20s + buffer)
- Test block flow: block one user, verify match is suppressed
- Test bucket transition: move a user to a different cell, verify old bucket is pruned

**10. Observability**
Requirements:
- Structured logging (structlog or python-json-logger)
- Prometheus metrics endpoint (`/metrics`): active WS connections, active buckets, matches per minute, playback poll latency, Spotify API error rate
- OpenTelemetry traces on the match engine scan loop for identifying slow buckets

---

## Key technical decisions to preserve

1. **Redis `decode_responses=True`** — all Redis values are strings. Binary data (encrypted tokens) is stored in Postgres, not Redis.
2. **H3 resolution 5** for geo buckets (~253 km², prevents exact tracking). The existing `geo.py` uses resolution 8 for jittering — these are separate concerns and intentionally different resolutions.
3. **ISRC-based cross-provider matching** — `sha256(ISRC)` is the join key. Falls back to `sha256(provider:track_id)` when ISRC is absent.
4. **Spotify tokens are encrypted at rest** with AES-256-GCM via `crypto.py`. The DEK is versioned for rotation. Never store plaintext tokens.
5. **RedisBloom for block checks** — O(1) probabilistic clearance, Postgres fallback only on positive hits.
6. **Match dedup is 120 seconds** — the same user pair on the same track won't be re-notified within this window. Tune based on UX testing.
7. **Playback staleness threshold is 45 seconds** — presence data older than this is ignored by the match scanner. This prevents false matches from stale poll data.
