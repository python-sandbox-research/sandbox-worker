ALTER TABLE execution_inbox
    ADD COLUMN created_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    ADD COLUMN completed_at timestamptz;

CREATE INDEX inbox_cleanup ON execution_inbox (COALESCE(completed_at, created_at))
    WHERE status IN ('completed', 'skipped');

CREATE TABLE execution_receipts (
    id uuid PRIMARY KEY,
    session_id varchar(128) NOT NULL,
    step_number bigint NOT NULL,
    status text NOT NULL CHECK (status IN ('completed', 'skipped')),
    fingerprint bytea NOT NULL,
    UNIQUE (session_id, step_number)
);

CREATE VIEW execution_steps AS
    SELECT session_id, step_number, status FROM execution_inbox
    UNION ALL
    SELECT session_id, step_number, status FROM execution_receipts;
