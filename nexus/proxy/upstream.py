"""HTTP client for calls to the AI providers.

One aiohttp session per worker. It replaced httpx, whose connection pool gets
slower as more calls are in flight, and AI calls are slow enough that there
are always many in flight.
"""
import aiohttp

from nexus.config import get_settings

_session: aiohttp.ClientSession | None = None


def get_session() -> aiohttp.ClientSession:
    """Created on first use, because it has to belong to a running event loop."""
    global _session
    if _session is None or _session.closed:
        _session = aiohttp.ClientSession(
            # No connection limit here. Rate limits decide how much gets through.
            connector=aiohttp.TCPConnector(limit=0, ttl_dns_cache=60),
            timeout=aiohttp.ClientTimeout(
                total=None, sock_connect=10,
                sock_read=get_settings().upstream_timeout_seconds),
            cookie_jar=aiohttp.DummyCookieJar(),  # never mix callers' cookies
        )
    return _session


async def close() -> None:
    if _session is not None and not _session.closed:
        await _session.close()
