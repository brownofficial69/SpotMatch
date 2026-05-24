from __future__ import annotations

import hashlib
import uuid
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------

class MusicProvider(str, Enum):
    SPOTIFY = "spotify"
    APPLE_MUSIC = "apple_music"


class WSEventType(str, Enum):
    SONG_MATCH = "song_match"
    MATCH_EXPIRED = "match_expired"
    PRESENCE_UPDATE = "presence_update"
    ERROR = "error"


# ---------------------------------------------------------------------------
# Auth schemas
# ---------------------------------------------------------------------------

class RegisterRequest(BaseModel):
    email: str
    password: str = Field(min_length=8)


class LoginRequest(BaseModel):
    email: str
    password: str


class AuthResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    user_id: str


class AppleMusicAuthRequest(BaseModel):
    user_token: str


# ---------------------------------------------------------------------------
# Existing streaming DTOs (preserved for backward compat)
# ---------------------------------------------------------------------------

class SpotifyPlaybackDTO(BaseModel):
    track_id: str
    is_playing: bool
    progress_ms: int
    server_timestamp: int


class StreamControlMessage(BaseModel):
    type: str = "control"
    command: str
    reason: str


# ---------------------------------------------------------------------------
# Unified Track Metadata (provider-agnostic canonical form)
# ---------------------------------------------------------------------------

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
        ..., description="Deterministic content hash for cross-provider dedup"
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


# ---------------------------------------------------------------------------
# Spotify OAuth PKCE DTOs
# ---------------------------------------------------------------------------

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


# ---------------------------------------------------------------------------
# Location / Geo DTOs
# ---------------------------------------------------------------------------

class LocationUpdate(BaseModel):
    latitude: float = Field(ge=-90.0, le=90.0)
    longitude: float = Field(ge=-180.0, le=180.0)
    accuracy_meters: float | None = Field(default=None, ge=0)

    @field_validator("latitude", "longitude")
    @classmethod
    def reject_null_island(cls, v: float, info) -> float:
        return v

    def is_null_island(self) -> bool:
        return self.latitude == 0.0 and self.longitude == 0.0


# ---------------------------------------------------------------------------
# Presence / Currently-Playing State
# ---------------------------------------------------------------------------

class UserPresence(BaseModel):
    user_id: str
    track: UnifiedTrack | None = None
    h3_cell: str | None = None
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    is_active: bool = True


# ---------------------------------------------------------------------------
# WebSocket Match Event Envelope
# ---------------------------------------------------------------------------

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
    event: WSEventType
    payload: dict[str, Any]
    server_ts: int = Field(
        default_factory=lambda: int(datetime.now(timezone.utc).timestamp() * 1000)
    )


# ---------------------------------------------------------------------------
# Match persistence schemas
# ---------------------------------------------------------------------------

class MatchRespondRequest(BaseModel):
    action: Literal["accepted", "declined"]


class MatchResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    user_a_id: uuid.UUID
    user_b_id: uuid.UUID
    track_internal_id: str
    track_title: str | None
    h3_cell: str
    status: str
    created_at: datetime
