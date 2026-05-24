from __future__ import annotations

import asyncio
import base64
import hashlib
import logging
import os
import random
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

    async def exchange_code(self, code: str, state: str, db: AsyncSession) -> dict:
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
            raise SpotifyOAuthError(f"No Spotify token on file for user {user_id}")

        margin = datetime.now(timezone.utc) + timedelta(seconds=60)
        if row.expires_at > margin:
            return token_vault.decrypt(
                row.encrypted_access_token, row.iv, row.auth_tag
            )

        lock_key = f"lock:spotify_refresh:{user_id}"

        # Try to win the refresh lock. If another worker is already refreshing,
        # back off exponentially (with jitter) and re-check the DB row each
        # time — the lock winner should publish a fresh token within ~1s.
        backoff_schedule = [1.0, 2.0, 4.0]
        for attempt, base_sleep in enumerate(backoff_schedule):
            lock_acquired = await self._redis.set(lock_key, "1", nx=True, ex=10)
            if lock_acquired:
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

            jitter = random.uniform(0, base_sleep * 0.3)
            sleep_for = base_sleep + jitter
            logger.debug(
                "Refresh lock contended for user %s — attempt %d, sleeping %.2fs",
                user_id, attempt + 1, sleep_for,
            )
            await asyncio.sleep(sleep_for)

            row = await self._load_token_row(db, user_id)
            if row and row.expires_at > datetime.now(timezone.utc):
                return token_vault.decrypt(
                    row.encrypted_access_token, row.iv, row.auth_tag
                )

        raise SpotifyOAuthError(
            "Token refresh contention exceeded retry budget"
        )

    async def _request_tokens(self, grant_type: str, extra_params: dict) -> dict:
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
            select(SpotifyOAuthToken).where(SpotifyOAuthToken.user_id == user_id)
        )
        return result.scalar_one_or_none()


class SpotifyOAuthError(Exception):
    pass
