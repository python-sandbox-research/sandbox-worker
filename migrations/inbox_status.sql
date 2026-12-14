ALTER TABLE execution_inbox DROP CONSTRAINT execution_inbox_status_check;

UPDATE execution_inbox SET status = 'skipped' WHERE status = 'mocked';

ALTER TABLE execution_inbox ADD CONSTRAINT execution_inbox_status_check
    CHECK (status IN ('pending', 'completed', 'skipped'));
