"""The work queue: every rule about who may fetch what, and when, is SQL here."""

from dataclasses import dataclass
from pathlib import Path

from psycopg.errors import DeadlockDetected

MAX_ATTEMPTS = 5

# Three steps in one statement:
#   1. lock one host whose politeness clock has run out and that has work.
#      SKIP LOCKED makes concurrent workers take different hosts, not wait.
#      NO KEY UPDATE does not clash with the foreign key checks in complete().
#   2. push that host's clock forward.
#   3. lease its shallowest queued URL.
CLAIM = """
WITH ready AS (
    SELECT h.host
    FROM hosts h
    WHERE h.next_fetch_at <= now()
      AND EXISTS (SELECT FROM urls u
                  WHERE u.host = h.host AND u.status = 'queued' AND u.available_at <= now())
    ORDER BY h.next_fetch_at
    LIMIT 1
    FOR NO KEY UPDATE SKIP LOCKED
), clock AS (
    UPDATE hosts h SET next_fetch_at = clock_timestamp() + h.delay
    FROM ready WHERE h.host = ready.host
    RETURNING h.host, h.robots_txt
), next AS (
    SELECT u.id, clock.robots_txt
    FROM urls u JOIN clock USING (host)
    WHERE u.status = 'queued' AND u.available_at <= now()
    ORDER BY u.depth, u.id
    LIMIT 1
    FOR UPDATE OF u SKIP LOCKED
)
UPDATE urls u
SET status = 'leased', attempts = u.attempts + 1,
    lease_until = now() + make_interval(secs => %(lease)s)
FROM next WHERE u.id = next.id
RETURNING u.id, u.url, u.host, u.depth, u.attempts, next.robots_txt
"""


@dataclass
class Job:
    id: int
    url: str
    host: str
    depth: int
    attempt: int  # doubles as a fencing token, see complete()
    robots_txt: str | None


async def create_schema(conn):
    await conn.execute(Path(__file__).with_name("schema.sql").read_text())


async def add_seeds(conn, seeds, delay):
    """seeds: (host, url) pairs. Adding a host is what puts it in scope."""
    async with conn.transaction():
        for host, url in sorted(seeds):
            await conn.execute(
                "INSERT INTO hosts (host, delay) VALUES (%s, make_interval(secs => %s)) "
                "ON CONFLICT DO NOTHING", (host, delay))
            await conn.execute(
                "INSERT INTO urls (url, host, depth) VALUES (%s, %s, 0) ON CONFLICT DO NOTHING",
                (url, host))


async def claim(conn, lease_seconds):
    row = await (await conn.execute(CLAIM, {"lease": lease_seconds})).fetchone()
    return Job(*row) if row else None


async def recover_expired(conn):
    """Give back URLs whose worker died (kill -9, power loss) mid-fetch."""
    cursor = await conn.execute(
        """UPDATE urls SET status = CASE WHEN attempts >= %s THEN 'failed' ELSE 'queued' END,
                           last_error = 'lease expired'
           WHERE id IN (SELECT id FROM urls
                        WHERE status = 'leased' AND lease_until < now()
                        FOR UPDATE SKIP LOCKED)""", (MAX_ATTEMPTS,))
    return cursor.rowcount


async def _finish(conn, job, status):
    """Close the lease, but only if it is still ours.

    A worker that stalls past its lease may wake up after someone else took the
    URL. Its attempt number is then stale and nothing matches.
    """
    cursor = await conn.execute(
        "UPDATE urls SET status = %s, last_error = NULL "
        "WHERE id = %s AND status = 'leased' AND attempts = %s", (status, job.id, job.attempt))
    return cursor.rowcount == 1


async def complete(conn, job, http_status, page, max_depth):
    """Store a page and queue its links in one transaction: all of it or none.

    Returns False if the lease was lost. The transaction can safely run again,
    so a deadlock (see _queue_links) costs a retry, never a page.
    """
    for attempt in range(3):
        try:
            async with conn.transaction():
                return await _store(conn, job, http_status, page, max_depth)
        except DeadlockDetected:
            if attempt == 2:
                raise


async def _store(conn, job, http_status, page, max_depth):
    if not await _finish(conn, job, "done"):
        return False
    if page:
        await conn.execute(
            "INSERT INTO contents (sha256, title, html) VALUES (%s, %s, %s) "
            "ON CONFLICT DO NOTHING", (page.sha256, page.title, page.html))
    await conn.execute(
        "INSERT INTO pages (url_id, http_status, sha256) VALUES (%s, %s, %s)",
        (job.id, http_status, page.sha256 if page else None))
    if page and (page.links or page.images):
        async with conn.cursor() as cursor:
            async with cursor.copy("COPY links (page_id, kind, target) FROM STDIN") as copy:
                for kind, targets in (("page", page.links), ("image", page.images)):
                    for target in targets:
                        await copy.write_row((job.id, kind, target))
    if page and page.links and job.depth < max_depth:
        await _queue_links(conn, page.links, job.depth + 1)
    return True


async def _queue_links(conn, links, depth):
    """Add URLs we have not seen, on hosts we were asked to crawl.

    ON CONFLICT alone is correct but can deadlock: it waits for any worker that
    is updating the conflicting row. Two pages that link to each other, saved at
    the same time, would wait for each other. So known URLs are filtered out
    first, and new ones are inserted in one global order.
    """
    await conn.execute(
        """INSERT INTO urls (url, host, depth)
           SELECT l.url, h.host, %s
           FROM unnest(%s::text[], %s::text[]) AS l (url, host)
           JOIN hosts h USING (host)
           WHERE NOT EXISTS (SELECT FROM urls u WHERE u.url = l.url)
           ORDER BY l.url
           ON CONFLICT (url) DO NOTHING""",
        (depth, list(links), list(links.values())))


async def block(conn, job):
    return await _finish(conn, job, "blocked")


async def retry_later(conn, job, error):
    """Exponential backoff: 2, 4, 8, 16 seconds, then give up."""
    await conn.execute(
        """UPDATE urls SET status = CASE WHEN attempts >= %s THEN 'failed' ELSE 'queued' END,
                           available_at = now() + make_interval(secs => 2 ^ attempts),
                           last_error = %s
           WHERE id = %s AND status = 'leased' AND attempts = %s""",
        (MAX_ATTEMPTS, error[:500], job.id, job.attempt))


async def save_robots(conn, host, robots_txt, crawl_delay):
    await conn.execute(
        "UPDATE hosts SET robots_txt = %s, delay = greatest(delay, make_interval(secs => %s)) "
        "WHERE host = %s", (robots_txt, crawl_delay or 0, host))


async def unfinished(conn):
    row = await (await conn.execute(
        "SELECT EXISTS (SELECT FROM urls WHERE status IN ('queued', 'leased'))")).fetchone()
    return row[0]


async def counts(conn):
    rows = await (await conn.execute(
        "SELECT status, count(*) FROM urls GROUP BY status ORDER BY status")).fetchall()
    return dict(rows)
