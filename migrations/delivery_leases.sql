ALTER TABLE result_outbox ADD COLUMN available_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP;
CREATE INDEX result_outbox_ready ON result_outbox (available_at, sequence);
CREATE INDEX result_outbox_session ON result_outbox ((payload->>'session_id'), sequence);

ALTER TABLE execution_inbox ADD COLUMN replay_at timestamptz NOT NULL DEFAULT (CURRENT_TIMESTAMP + INTERVAL '1 minute');
CREATE INDEX pending_replays ON execution_inbox (replay_at) WHERE status = 'pending' AND step_number > 1;
