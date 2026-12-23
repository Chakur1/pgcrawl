import asyncio
import os

import psycopg
import pytest

from pgcrawl import queue
from pgcrawl.page import parse
from pgcrawl.worker import Worker

from site_server import Site

DSN = os.environ.get("PGCRAWL_TEST_DSN", "dbname=pgcrawl_test")


def run(scenario):
    """Run an async test against an empty schema."""
    async def wrapped():
        try:
            conn = await psycopg.AsyncConnection.connect(DSN, autocommit=True)
        except psycopg.OperationalError:
            pytest.skip("no PostgreSQL test database")
        async with conn:
            await conn.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
            await queue.create_schema(conn)
            await asyncio.wait_for(scenario(conn), 60)
    asyncio.run(wrapped())


async def rows(conn, sql):
    return await (await conn.execute(sql)).fetchall()


async def crawl(conn, site, hosts=1, delay=0.0, paths=("/",), workers=1, **options):
    await site.start()
    seeds = [(site.host(i), f"http://{site.host(i)}{p}") for i in range(hosts) for p in paths]
    await queue.add_seeds(conn, seeds, delay)
    await asyncio.gather(*(Worker(DSN, 5, exit_when_done=True, **options).run() for _ in range(workers)))
    await site.stop()


def test_two_workers_fetch_every_page_exactly_once():
    async def scenario(conn):
        site = Site(pages=30)
        await crawl(conn, site, hosts=3, workers=2)
        assert await queue.counts(conn) == {"done": 3 * 30}
        assert all(len(times) == 1 for times in site.hits.values())
        assert (await rows(conn, "SELECT count(*) FROM links WHERE kind = 'image'"))[0][0] == 90
    run(scenario)


def test_identical_bodies_are_stored_once():
    async def scenario(conn):
        await crawl(conn, Site(pages=1), paths=("/", "/p/0"))  # both serve the same bytes
        assert await rows(conn, "SELECT count(*), count(DISTINCT sha256) FROM pages") == [(2, 1)]
        assert await rows(conn, "SELECT count(*) FROM contents") == [(1,)]
    run(scenario)


def test_politeness_delay_holds_across_workers():
    async def scenario(conn):
        site = Site(pages=8)
        await crawl(conn, site, delay=0.2, workers=3)
        times = sorted(t for hits in site.hits.values() for t in hits)
        assert len(times) == 8
        assert min(b - a for a, b in zip(times, times[1:])) > 0.15  # 0.2 minus network jitter
    run(scenario)


def test_robots_txt_is_obeyed():
    async def scenario(conn):
        site = Site(pages=1, robots="User-agent: *\nDisallow: /private/\nCrawl-delay: 0.1")
        await crawl(conn, site, paths=("/", "/private/x"))
        assert await queue.counts(conn) == {"blocked": 1, "done": 1}
        assert not any(path.startswith("/private") for _, path in site.hits)
    run(scenario)


def test_server_errors_are_retried_with_backoff():
    async def scenario(conn):
        site = Site(pages=0, crash_first=1)
        await crawl(conn, site, paths=("/flaky",))
        (first, second), = [t for (_, path), t in site.hits.items() if path == "/flaky"]
        assert second - first >= 1.9
        assert set(await queue.counts(conn)) == {"done"}
    run(scenario)


def test_redirect_target_goes_through_the_queue():
    async def scenario(conn):
        await crawl(conn, Site(pages=1), paths=("/moved",))
        found = await rows(conn, "SELECT p.http_status, u.depth FROM pages p JOIN urls u ON u.id = p.url_id ORDER BY 2")
        assert found[:2] == [(301, 0), (200, 1)]
    run(scenario)


def test_links_to_hosts_we_did_not_add_are_recorded_but_not_followed():
    async def scenario(conn):
        await queue.add_seeds(conn, [("a.test", "http://a.test/")], 0)
        job = await queue.claim(conn, 60)
        page = parse(job.url, b'<a href="http://other.test/">x</a><a href="/in">y</a>')
        assert await queue.complete(conn, job, 200, page, max_depth=5)
        assert await rows(conn, "SELECT target FROM links ORDER BY 1") == [("http://a.test/in",), ("http://other.test/",)]
        assert await rows(conn, "SELECT url FROM urls WHERE status = 'queued'") == [("http://a.test/in",)]
    run(scenario)


def test_worker_that_lost_its_lease_cannot_save():
    async def scenario(conn):
        await queue.add_seeds(conn, [("a.test", "http://a.test/")], 0)
        slow = await queue.claim(conn, lease_seconds=0)
        assert await queue.recover_expired(conn) == 1
        fast = await queue.claim(conn, lease_seconds=60)
        assert (slow.id, slow.attempt, fast.attempt) == (fast.id, 1, 2)
        assert await queue.complete(conn, slow, 200, None, 5) is False
        assert await queue.complete(conn, fast, 200, None, 5) is True
    run(scenario)


def test_a_url_that_keeps_killing_workers_is_given_up():
    async def scenario(conn):
        await queue.add_seeds(conn, [("a.test", "http://a.test/")], 0)
        for _ in range(queue.MAX_ATTEMPTS):
            assert await queue.claim(conn, lease_seconds=0)
            await queue.recover_expired(conn)
        assert await queue.claim(conn, 60) is None
        assert await queue.counts(conn) == {"failed": 1}
    run(scenario)


def test_pages_that_link_to_each_other_do_not_deadlock():
    """Regression: saving a page used to wait for rows that other workers were
    finishing, and pages that link to each other could wait in a circle."""
    async def scenario(conn):
        deadlocks = "SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()"
        before = await rows(conn, deadlocks)
        await crawl(conn, Site(pages=60, mesh=True), hosts=4, workers=4)
        assert await queue.counts(conn) == {"done": 4 * 61}
        assert await rows(conn, deadlocks) == before
    run(scenario)
