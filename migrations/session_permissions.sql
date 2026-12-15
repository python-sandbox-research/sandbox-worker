ALTER TABLE session_states ADD COLUMN permissions jsonb NOT NULL DEFAULT '{}'
    CHECK (jsonb_typeof(permissions) = 'object');
