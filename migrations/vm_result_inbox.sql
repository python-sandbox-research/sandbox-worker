CREATE TABLE vm_result_inbox (
    execution_id uuid PRIMARY KEY REFERENCES execution_inbox(id) ON DELETE CASCADE,
    payload bytea
);
