use sandbox_framework::execution::execution_job::ExecutionJob;

pub fn job(id: i64, session: &str, step: i64) -> ExecutionJob {
    ExecutionJob {
        id,
        session_id: session.into(),
        step_number: step,
        code: "raise RuntimeError('must never execute')\n".into(),
        language: "python".into(),
        version: "3.15".into(),
    }
}
