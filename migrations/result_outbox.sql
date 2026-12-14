CREATE TABLE result_outbox (
    sequence bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    execution_id uuid NOT NULL UNIQUE REFERENCES execution_inbox(id),
    payload jsonb NOT NULL
);
