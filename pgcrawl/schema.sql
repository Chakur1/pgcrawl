-- One row per site. next_fetch_at is the politeness clock: whoever claims a
-- URL pushes it forward, so the limit holds across every worker and machine.
CREATE TABLE IF NOT EXISTS hosts (
    host           text PRIMARY KEY,
    delay          interval NOT NULL,
    next_fetch_at  timestamptz NOT NULL DEFAULT now(),
    robots_txt     text            -- NULL until fetched, '' when the site has none
);
CREATE INDEX IF NOT EXISTS hosts_by_clock ON hosts (next_fetch_at);

-- The crawl frontier is also the work queue.
CREATE TABLE IF NOT EXISTS urls (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    url           text NOT NULL UNIQUE,
    host          text NOT NULL REFERENCES hosts,
    depth         int NOT NULL,
    status        text NOT NULL DEFAULT 'queued'
                  CHECK (status IN ('queued', 'leased', 'done', 'failed', 'blocked')),
    attempts      int NOT NULL DEFAULT 0,
    available_at  timestamptz NOT NULL DEFAULT now(),  -- later than now() while backing off
    lease_until   timestamptz,
    last_error    text
);
-- Partial indexes stay small: finished URLs leave them.
CREATE INDEX IF NOT EXISTS urls_queued ON urls (host, depth, id) WHERE status = 'queued';
CREATE INDEX IF NOT EXISTS urls_leased ON urls (lease_until) WHERE status = 'leased';

-- Identical bodies are stored once, however many URLs serve them.
CREATE TABLE IF NOT EXISTS contents (
    sha256  bytea PRIMARY KEY,
    title   text,
    html    text NOT NULL
);

CREATE TABLE IF NOT EXISTS pages (
    url_id       bigint PRIMARY KEY REFERENCES urls,
    http_status  int NOT NULL,
    sha256       bytea REFERENCES contents,
    fetched_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS links (
    page_id  bigint NOT NULL REFERENCES pages,
    kind     text NOT NULL CHECK (kind IN ('page', 'image')),
    target   text NOT NULL,
    PRIMARY KEY (page_id, kind, target)
);
