-- 0001 · The whole schema.
--
-- Four tables. The one that matters is ingest_rows, and what matters about it is its primary
-- key: (job_id, line_no). That key is the entire exactly-once guarantee. A chunk handed to two
-- workers, or to the same worker twice after a crash, produces the same inserts, and the second
-- set collides and is dropped. Nothing upstream has to be careful.

CREATE TYPE job_status   AS ENUM ('pending', 'running', 'completed', 'failed');
CREATE TYPE chunk_status AS ENUM ('pending', 'running', 'done', 'dead');


-- One uploaded file.
CREATE TABLE ingest_jobs (
    id           uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    filename     text        NOT NULL,
    stored_path  text        NOT NULL,
    byte_size    bigint      NOT NULL CHECK (byte_size >= 0),
    total_rows   bigint      NOT NULL CHECK (total_rows >= 0),
    status       job_status  NOT NULL DEFAULT 'pending',
    created_at   timestamptz NOT NULL DEFAULT now(),
    finished_at  timestamptz
);

CREATE INDEX ingest_jobs_recent ON ingest_jobs (created_at DESC);


-- The queue. A chunk is a byte range of the file that begins on a line boundary, worked out
-- during upload in the same pass that counts the lines, so a worker can seek straight to its
-- own slice without reading a byte of anyone else's.
CREATE TABLE ingest_chunks (
    id               bigserial    PRIMARY KEY,
    job_id           uuid         NOT NULL REFERENCES ingest_jobs (id) ON DELETE CASCADE,
    seq              int          NOT NULL,
    byte_from        bigint       NOT NULL,
    byte_to          bigint       NOT NULL,
    line_from        bigint       NOT NULL,
    row_count        int          NOT NULL CHECK (row_count > 0),
    status           chunk_status NOT NULL DEFAULT 'pending',
    attempts         int          NOT NULL DEFAULT 0,
    claimed_by       text,
    lease_expires_at timestamptz,
    last_error       text,

    UNIQUE (job_id, seq),
    CHECK (byte_to > byte_from),

    -- A claimed chunk without a deadline would be claimed forever: the reaper looks for an
    -- expiry it can compare against now(), and NULL is not less than anything.
    CONSTRAINT running_chunks_have_a_lease
        CHECK (status <> 'running' OR (claimed_by IS NOT NULL AND lease_expires_at IS NOT NULL))
);

-- The claim query reads exactly this: unfinished chunks, oldest deadline first, where a pending
-- chunk (NULL deadline) sorts ahead of any running one. Partial, because within minutes most
-- rows are 'done' and will never be looked for this way again — on a million-chunk table the
-- index stays the size of the backlog rather than the size of the history.
CREATE INDEX ingest_chunks_claimable
    ON ingest_chunks (lease_expires_at NULLS FIRST, id)
    WHERE status IN ('pending', 'running');

CREATE INDEX ingest_chunks_by_job ON ingest_chunks (job_id, status);


-- Accepted rows. The payload is the parsed record; the key is where the guarantee lives.
CREATE TABLE ingest_rows (
    job_id  uuid   NOT NULL REFERENCES ingest_jobs (id) ON DELETE CASCADE,
    line_no bigint NOT NULL,
    payload jsonb  NOT NULL,

    PRIMARY KEY (job_id, line_no)
);


-- Rejected rows, one per line, with the rule that rejected it. Deliberately a table and not a
-- log line: "which rows failed and why" is the question every person who uploads a file asks,
-- and answering it by grepping stdout is not answering it. Keyed the same way as ingest_rows,
-- for the same reason — a reprocessed chunk must not report the same bad row twice.
CREATE TABLE ingest_rejects (
    job_id  uuid   NOT NULL REFERENCES ingest_jobs (id) ON DELETE CASCADE,
    line_no bigint NOT NULL,
    rule    text   NOT NULL,
    detail  text,
    raw     text   NOT NULL,

    PRIMARY KEY (job_id, line_no)
);

CREATE INDEX ingest_rejects_by_rule ON ingest_rejects (job_id, rule);
