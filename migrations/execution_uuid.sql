-- Must match the API migration and the v1 decoder, including redeliveries.
ALTER TABLE execution_inbox DROP CONSTRAINT execution_inbox_id_check;
ALTER TABLE execution_inbox ALTER COLUMN id TYPE uuid USING
    ('000000000000800' || to_hex(id >> 60) || '8' || right(lpad(to_hex(id), 16, '0'), 15))::uuid;
ALTER TABLE execution_inbox ADD CONSTRAINT execution_inbox_id_v8
    CHECK (id::text ~ '^.{14}8.{4}[89ab]');
