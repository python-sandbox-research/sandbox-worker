WITH expired AS (
    SELECT id FROM execution_inbox
    WHERE status IN ('completed', 'skipped')
      AND COALESCE(completed_at, created_at) < CURRENT_TIMESTAMP - INTERVAL '30 days'
      AND NOT EXISTS (SELECT 1 FROM result_outbox WHERE execution_id = execution_inbox.id)
    ORDER BY COALESCE(completed_at, created_at)
    LIMIT 500 FOR UPDATE SKIP LOCKED
), removed AS (
    DELETE FROM execution_inbox WHERE id IN (SELECT id FROM expired)
    RETURNING id, session_id, step_number, status, code, language, version
)
INSERT INTO execution_receipts (id, session_id, step_number, status, fingerprint)
SELECT id, session_id, step_number, status,
       sha256(convert_to(jsonb_build_array(code, language, version)::text, 'UTF8'))
FROM removed;
