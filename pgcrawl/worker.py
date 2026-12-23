"""The crawl loop: claim, fetch, store, repeat, until told to stop."""

import asyncio
import logging
import signal
from urllib.parse import urljoin
from urllib.robotparser import RobotFileParser

import aiohttp
from psycopg_pool import AsyncConnectionPool

from . import queue
from .page import normalize, parse

log = logging.getLogger("pgcrawl")

AGENT = "pgcrawl"
MAX_BODY = 5 * 1024 * 1024
REDIRECTS = {301, 302, 303, 307, 308}


class Worker:
    def __init__(self, dsn, concurrency=20, lease=60, max_depth=10, exit_when_done=False):
        self.dsn = dsn
        self.concurrency = concurrency
        self.lease = lease
        self.max_depth = max_depth
        self.exit_when_done = exit_when_done
        self.stopping = asyncio.Event()
        self.fetched = 0

    async def run(self):
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, self.stopping.set)
        # A fetch must end before its lease does, or another worker repeats it.
        timeout = aiohttp.ClientTimeout(total=self.lease / 2)
        headers = {"User-Agent": f"{AGENT}/0.1"}
        async with (
            AsyncConnectionPool(self.dsn, min_size=1, max_size=8,
                                kwargs={"autocommit": True}) as self.db,
            aiohttp.ClientSession(timeout=timeout, headers=headers) as self.http,
            asyncio.TaskGroup() as tasks,
        ):
            tasks.create_task(self._recover_loop())
            for _ in range(self.concurrency):
                tasks.create_task(self._fetch_loop())
        log.info("stopped cleanly after %d pages", self.fetched)

    async def _pause(self, seconds):
        """Sleep, but wake up at once on SIGTERM."""
        try:
            await asyncio.wait_for(self.stopping.wait(), seconds)
        except TimeoutError:
            pass

    async def _recover_loop(self):
        while not self.stopping.is_set():
            async with self.db.connection() as conn:
                recovered = await queue.recover_expired(conn)
                if recovered:
                    log.warning("recovered %d URLs from dead workers", recovered)
                if self.exit_when_done and not await queue.unfinished(conn):
                    self.stopping.set()
            await self._pause(1)

    async def _fetch_loop(self):
        idle = 0.02
        while not self.stopping.is_set():
            async with self.db.connection() as conn:
                job = await queue.claim(conn, self.lease)
            if job is None:
                await self._pause(idle)
                idle = min(idle * 2, 0.5)
                continue
            idle = 0.02
            await self._process(job)

    async def _process(self, job):
        try:
            if not await self._allowed(job):
                async with self.db.connection() as conn:
                    await queue.block(conn, job)
                return
            status, page = await self._fetch(job.url)
        except (aiohttp.ClientError, TimeoutError, ValueError) as exc:  # ValueError: odd hostnames
            async with self.db.connection() as conn:
                await queue.retry_later(conn, job, repr(exc))
            return
        async with self.db.connection() as conn:
            if await queue.complete(conn, job, status, page, self.max_depth):
                self.fetched += 1

    async def _fetch(self, url):
        async with self.http.get(url, allow_redirects=False) as response:
            if response.status == 429 or response.status >= 500:
                response.raise_for_status()  # temporary: goes back to the queue
            if response.status in REDIRECTS:
                # Queue the target like any link, so it gets its own robots.txt
                # check and politeness delay instead of being fetched right now.
                target = normalize(response.headers.get("Location", ""), url)
                page = parse(url, b"")
                page.links = {target[0]: target[1]} if target else {}
                return response.status, page
            if response.status != 200 or response.content_type != "text/html":
                return response.status, None
            body = bytearray()
            async for chunk in response.content.iter_chunked(65536):
                body += chunk
                if len(body) > MAX_BODY:
                    return response.status, None
            return response.status, parse(url, bytes(body), response.charset or "utf-8")

    async def _allowed(self, job):
        text = job.robots_txt
        rules = RobotFileParser()
        if text is None:
            text = await self._fetch_robots(job)
            rules.parse(text.splitlines())
            async with self.db.connection() as conn:
                await queue.save_robots(conn, job.host, text, rules.crawl_delay(AGENT))
        else:
            rules.parse(text.splitlines())
        return rules.can_fetch(AGENT, job.url)

    async def _fetch_robots(self, job):
        """RFC 9309: 4xx means no rules, 5xx means assume we are not welcome yet."""
        async with self.http.get(urljoin(job.url, "/robots.txt")) as response:
            if response.status >= 500:
                response.raise_for_status()
            if response.status >= 400:
                return ""
            body = await response.content.read(512 * 1024)
            return body.decode("utf-8", "replace").replace("\0", "")
