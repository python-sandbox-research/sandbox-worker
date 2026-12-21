ALTER TABLE execution_inbox
    ADD COLUMN failed_attempts integer NOT NULL DEFAULT 0 CHECK (failed_attempts >= 0),
    ADD COLUMN available_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP;

DROP INDEX pending_executions;
CREATE INDEX pending_executions ON execution_inbox (available_at, id) WHERE status = 'pending';
