from __future__ import annotations

import asyncio
import hashlib
import itertools
import json
import logging
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.blocks import BlockMiddleware
from app.geo_cluster import GeoClusterManager
from app.models import Match
from app.music_provider import BaseMusicProvider, ProviderAuthExpired, get_provider
from app.observability import (
    MATCH_DEDUP_HITS_TOTAL,
    MATCHES_EMITTED_TOTAL,
    PLAYBACK_POLL_DURATION,
    SPOTIFY_API_ERRORS_TOTAL,
)
from app.schemas import MusicProvider, WSEnvelope, WSEventType
from app.spotify_oauth import SpotifyOAuthManager
from app.ws_manager import ConnectionManager

logger = logging.getLogger(__name__)

POLL_INTERVAL_SECONDS = 20
MATCH_DEDUP_TTL_SECONDS = 120
PLAYBACK_STALE_SECONDS = 45
STALE_BUCKET_INTERVAL_SECONDS = 300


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
        self._tasks.append(asyncio.create_task(self._stale_bucket_reconcile_loop()))
        logger.info("MatchEngine started — poll=%ds", POLL_INTERVAL_SECONDS)

    async def stop(self) -> None:
        self._running = False
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        logger.info("MatchEngine stopped")

    # -------------------------------------------------------------------------
    # Playback polling
    # -------------------------------------------------------------------------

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
        with PLAYBACK_POLL_DURATION.time():
            presence = await self._geo.get_user_presence(user_id)
            if not presence:
                return

            provider_str = presence.get("provider", "spotify")
            try:
                provider_enum = (
                    MusicProvider(provider_str) if provider_str else MusicProvider.SPOTIFY
                )
            except ValueError:
                provider_enum = MusicProvider.SPOTIFY

            adapter: BaseMusicProvider = get_provider(provider_enum)

            try:
                access_token = await self._get_access_token(user_id, provider_enum)
                track = await adapter.get_currently_playing(access_token)
            except ProviderAuthExpired:
                SPOTIFY_API_ERRORS_TOTAL.labels(error_type="auth_expired").inc()
                logger.debug("Token expired for %s — skipping tick", user_id)
                await self._geo.set_user_track(user_id, None, None)
                return
            except Exception:
                SPOTIFY_API_ERRORS_TOTAL.labels(error_type="other").inc()
                logger.debug("Playback poll failed for %s", user_id, exc_info=True)
                return

            if track:
                await self._geo.set_user_track(
                    user_id, track.internal_id, track.provider.value
                )
            else:
                await self._geo.set_user_track(user_id, None, None)

    async def _get_access_token(self, user_id: str, provider: MusicProvider) -> str:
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

    # -------------------------------------------------------------------------
    # Match scanning
    # -------------------------------------------------------------------------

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

        scan_tasks = [self._scan_bucket(cell) for cell in active_buckets]
        await asyncio.gather(*scan_tasks, return_exceptions=True)

    async def _scan_bucket(self, h3_cell: str) -> None:
        members = await self._geo.get_bucket_members(h3_cell)
        if len(members) < 2:
            return

        member_list = list(members)
        presences = await self._geo.batch_get_presences(member_list)

        now = int(time.time())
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

        for track_id, user_ids in track_to_users.items():
            if len(user_ids) < 2:
                continue

            for user_a, user_b in itertools.combinations(sorted(user_ids), 2):
                await self._try_emit_match(user_a, user_b, track_id, h3_cell)

    async def _try_emit_match(
        self,
        user_a: str,
        user_b: str,
        track_internal_id: str,
        h3_cell: str,
    ) -> None:
        pair_key = (
            f"match:dedup:{_pair_hash(user_a, user_b)}:{track_internal_id}"
        )

        is_new = await self._redis.set(
            pair_key, "1", nx=True, ex=MATCH_DEDUP_TTL_SECONDS
        )
        if not is_new:
            MATCH_DEDUP_HITS_TOTAL.inc()
            return

        # Block check
        try:
            async with self._session_factory() as session:
                if await BlockMiddleware.is_blocked(session, user_a, user_b):
                    return
        except Exception:
            logger.debug("Block check failed for %s<->%s", user_a, user_b)

        # Persist match to database
        match_record = Match(
            user_a_id=uuid.UUID(user_a),
            user_b_id=uuid.UUID(user_b),
            track_internal_id=track_internal_id,
            h3_cell=h3_cell,
        )
        try:
            async with self._session_factory() as session:
                session.add(match_record)
                await session.commit()
        except Exception:
            logger.exception("Failed to persist match %s<->%s", user_a, user_b)

        match_id = str(match_record.id)

        track_payload: dict = {"internal_id": track_internal_id}
        for uid in (user_a, user_b):
            p = await self._geo.get_user_presence(uid)
            if p.get("track_internal_id") == track_internal_id:
                track_payload["provider"] = p.get("provider", "")
                break

        logger.info(
            "MATCH %s  [%s <-> %s]  track=%s  bucket=%s",
            match_id,
            user_a[:8],
            user_b[:8],
            track_internal_id[:12],
            h3_cell,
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
        MATCHES_EMITTED_TOTAL.inc()

    # -------------------------------------------------------------------------
    # Stale bucket reconciliation (Feature 6)
    # -------------------------------------------------------------------------

    async def _stale_bucket_reconcile_loop(self) -> None:
        while self._running:
            try:
                await self._reconcile_stale_buckets()
            except asyncio.CancelledError:
                return
            except Exception:
                logger.exception("stale_bucket_reconcile tick failed")
            await asyncio.sleep(STALE_BUCKET_INTERVAL_SECONDS)

    async def _reconcile_stale_buckets(self) -> None:
        active_buckets = await self._geo.get_active_buckets()
        pruned_users = 0

        for h3_cell in active_buckets:
            members = await self._geo.get_bucket_members(h3_cell)
            for uid in list(members):
                presence = await self._geo.get_user_presence(uid)
                if not presence:
                    pipe = self._redis.pipeline(transaction=False)
                    pipe.srem(f"geo:bucket:{h3_cell}", uid)
                    await pipe.execute()
                    pruned_users += 1

            size = await self._redis.scard(f"geo:bucket:{h3_cell}")
            if size == 0:
                pipe = self._redis.pipeline(transaction=False)
                pipe.srem("geo:active_buckets", h3_cell)
                pipe.delete(f"geo:bucket:{h3_cell}")
                await pipe.execute()

        if pruned_users:
            logger.info(
                "Stale bucket reconciliation: pruned %d ghost users across %d buckets",
                pruned_users,
                len(active_buckets),
            )


def _pair_hash(a: str, b: str) -> str:
    ordered = ":".join(sorted([a, b]))
    return hashlib.sha256(ordered.encode()).hexdigest()[:16]


def _build_match_json(
    match_id: str, user_a: str, user_b: str, track: dict
) -> str:
    return json.dumps(
        {
            "type": "song_match",
            "match_id": match_id,
            "users": [user_a, user_b],
            "track": track,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    )
