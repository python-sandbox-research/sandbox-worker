CREATE TABLE session_states (
    session_id varchar(128) PRIMARY KEY,
    state jsonb NOT NULL CHECK (jsonb_typeof(state) = 'object')
);
