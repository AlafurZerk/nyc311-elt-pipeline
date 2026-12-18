import asyncio
import logging
from collections.abc import AsyncIterator
from types import TracebackType
from typing import Any

import aiohttp

logger = logging.getLogger(__name__)

RETRYABLE_STATUSES = {429, 500, 502, 503, 504}

class NYC311Client:
    BASE_URL = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"

    def __init__(
            self,
            page_size: int = 1000,
            max_pages: int | None = None,
            app_token: str | None = None,
            max_retries: int = 5,
            backoff_factor: float = 1.0
    ) -> None:
        self.page_size = page_size
        self.max_pages = max_pages
        self.app_token = app_token
        self.max_retries = max_retries
        self.backoff_factor = backoff_factor
        self._session: aiohttp.ClientSession | None = None

    async def __aenter__(self) -> "NYC311Client":
        headers = {}
        if self.app_token:
            headers["X-App-Token"] = self.app_token

        timeout = aiohttp.ClientTimeout(total=35, connect=5, sock_read=30)
        self._session = aiohttp.ClientSession(headers=headers, timeout=timeout)
        return self

    async def __aexit__(
            self,
            exc_type: type[BaseException] | None,
            exc_val: BaseException | None,
            exc_tb: TracebackType | None
    ) -> None:
        if self._session is not None:
            await self._session.close()
            self._session = None

    async def _get_with_retry(self, params: dict[str, Any]) -> list[dict[str, Any]]:
        if self._session is None:
            raise RuntimeError("Client must be used inside `async with NYC311Client():`")

        for attempt in range(self.max_retries):
            try:
                async with self._session.get(self.BASE_URL, params=params) as response:
                    if response.status in RETRYABLE_STATUSES:
                        wait_time = self.backoff_factor * (2**attempt)
                        logger.warning(
                            "HTTP %d (attempt %d/%d). Retrying in %.1fs..",
                            response.status,
                            attempt + 1,
                            self.max_retries,
                            wait_time,
                        )
                        if attempt == self.max_retries - 1:
                            response.raise_for_status()
                        await asyncio.sleep(wait_time)
                        continue

                    response.raise_for_status()
                    return await response.json()

            except (aiohttp.ClientError, TimeoutError) as exc:
                wait_time = self.backoff_factor * (2**attempt)
                logger.warning(
                    "Network error: %s (attempt %d/%d). Retrying in %.1fs...",
                    exc,
                    attempt + 1,
                    self.max_retries,
                    wait_time,
                )
                if attempt == self.max_retries - 1:
                    raise
                await asyncio.sleep(wait_time)

        return []

    async def fetch_batches(self, updated_since: str) -> AsyncIterator[list[dict[str, Any]]]:
        offset = 0
        page = 0

        while True:
            if self.max_pages is not None and page >= self.max_pages:
                break

            params = {
                "$select": "*,:updated_at",
                "$where": f":updated_at >= '{updated_since}'",
                "$order": ":updated_at ASC, unique_key ASC",
                "$limit": self.page_size,
                "$offset": offset,
            }

            batch = await self._get_with_retry(params)
            if not batch:
                break

            page += 1
            logger.info("Fetched page %d (%d records, offset=%d", page, len(batch), offset)
            yield batch

            if len(batch) < self.page_size:
                break

            offset += self.page_size

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    async def _smoke_test() -> None:
        async with NYC311Client(page_size=5, max_pages=2) as client:
            batches = [b async for b in client.fetch_batches("2026-12-16T00:00:00.000")]
            print(
                f"Batches: {len(batches)}, "
                f"Sample key: {batches[0][0]['unique_key']}, "
                f"Updated: {batches[0][0][':updated_at']}"
            )

    asyncio.run(_smoke_test())

