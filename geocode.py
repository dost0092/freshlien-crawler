"""Forward geocoding via OpenStreetMap Nominatim (address → lat/lng)."""

from __future__ import annotations

import asyncio
import logging
import os
import time
from typing import Any

import httpx

log = logging.getLogger("freshlien.scraper")

NOMINATIM_URL = "https://nominatim.openstreetmap.org/search"
# Nominatim usage policy: max 1 request per second
MIN_INTERVAL_SEC = float(os.environ.get("NOMINATIM_MIN_INTERVAL", "1.1"))


def format_query(
    property_address: str | None,
    city: str | None,
    state: str | None,
    zip_code: str | None,
) -> str | None:
    parts: list[str] = []
    if property_address and property_address.strip():
        parts.append(property_address.strip())
    if city and city.strip():
        parts.append(city.strip())
    if state and state.strip():
        parts.append(state.strip())
    if zip_code and str(zip_code).strip():
        parts.append(str(zip_code).strip())
    if not parts:
        return None
    return ", ".join(parts)


class NominatimGeocoder:
    def __init__(self) -> None:
        user_agent = os.environ.get(
            "NOMINATIM_USER_AGENT",
            "FreshLienCrawler/1.0 (foreclosure data; contact: support@freshlien.com)",
        )
        self._client = httpx.AsyncClient(
            timeout=30.0,
            headers={"User-Agent": user_agent},
        )
        self._lock = asyncio.Lock()
        self._last_request_at = 0.0
        self._cache: dict[str, tuple[float | None, float | None]] = {}

    async def close(self) -> None:
        await self._client.aclose()

    async def _rate_limit(self) -> None:
        async with self._lock:
            elapsed = time.monotonic() - self._last_request_at
            if elapsed < MIN_INTERVAL_SEC:
                await asyncio.sleep(MIN_INTERVAL_SEC - elapsed)
            self._last_request_at = time.monotonic()

    async def geocode(
        self,
        property_address: str | None,
        city: str | None,
        state: str | None,
        zip_code: str | None,
    ) -> tuple[float | None, float | None]:
        query = format_query(property_address, city, state, zip_code)
        if not query:
            return None, None

        cache_key = query.lower()
        if cache_key in self._cache:
            return self._cache[cache_key]

        await self._rate_limit()

        params: dict[str, Any] = {
            "q": query,
            "format": "json",
            "limit": 1,
            "addressdetails": 0,
            "countrycodes": "us",
        }

        try:
            resp = await asyncio.wait_for(
                self._client.get(NOMINATIM_URL, params=params),
                timeout=float(os.environ.get("NOMINATIM_TIMEOUT", "20")),
            )
            resp.raise_for_status()
            data = resp.json()
            if not data:
                log.debug("Nominatim: no result for %s", query)
                result = (None, None)
            else:
                lat = float(data[0]["lat"])
                lon = float(data[0]["lon"])
                log.debug("Nominatim: %s → %.6f, %.6f", query, lat, lon)
                result = (lat, lon)
        except asyncio.TimeoutError:
            log.warning("Nominatim timeout for %r", query)
            result = (None, None)
        except Exception as e:
            log.warning("Nominatim geocode failed for %r: %s", query, e)
            result = (None, None)

        self._cache[cache_key] = result
        return result
