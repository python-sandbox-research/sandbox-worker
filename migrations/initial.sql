CREATE TABLE execution_inbox (
    id bigint PRIMARY KEY CHECK (id > 0),
    session_id varchar(128) NOT NULL,
    step_number bigint NOT NULL CHECK (step_number > 0),
    code text NOT NULL,
    language varchar(64) NOT NULL,
    version varchar(64) NOT NULL,
    status text NOT NULL CHECK (status IN ('pending', 'mocked')),
    UNIQUE (session_id, step_number)
);
CREATE INDEX pending_executions ON execution_inbox (id) WHERE status = 'pending';
