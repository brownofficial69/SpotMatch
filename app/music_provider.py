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
    async def get_currently_playing(self, access_token: str) -> UnifiedTrack | None:
        ...

    @abc.abstractmethod
    async def get_track_by_id(
        self, track_id: str, access_token: str
    ) -> UnifiedTrack | None:
        ...


class SpotifyProvider(BaseMusicProvider):
    provider = MusicProvider.SPOTIFY

    async def get_currently_playing(self, access_token: str) -> UnifiedTrack | None:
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

    async def get_currently_playing(self, access_token: str) -> UnifiedTrack | None:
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
            preview_url=(
                attrs.get("previews", [{}])[0].get("url")
                if attrs.get("previews")
                else None
            ),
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
