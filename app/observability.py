from __future__ import annotations

import logging

import structlog
from prometheus_client import Counter, Gauge, Histogram


def configure_structlog() -> None:
    """JSON-rendered structured logging with ISO timestamps."""
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=True,
    )
    # Mirror the stdlib root logger to INFO so uvicorn / sqlalchemy
    # records flow through with reasonable defaults.
    logging.basicConfig(level=logging.INFO, format="%(message)s")


# ---------------------------------------------------------------------------
# Prometheus metrics
# ---------------------------------------------------------------------------

WS_CONNECTIONS_ACTIVE = Gauge(
    "ws_connections_active",
    "Active WebSocket connections held by this worker",
)

GEO_BUCKETS_ACTIVE = Gauge(
    "geo_buckets_active",
    "Number of H3 cells with at least one active user",
)

MATCHES_EMITTED_TOTAL = Counter(
    "matches_emitted_total",
    "Match notifications successfully persisted and broadcast",
)

MATCH_DEDUP_HITS_TOTAL = Counter(
    "match_dedup_hits_total",
    "Match attempts blocked by the dedup window",
)

PLAYBACK_POLL_DURATION = Histogram(
    "playback_poll_duration_seconds",
    "Wall-clock time to poll a single user's currently-playing track",
    buckets=(0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
)

SPOTIFY_API_ERRORS_TOTAL = Counter(
    "spotify_api_errors_total",
    "Spotify API errors observed by the playback poller",
    labelnames=("error_type",),
)
