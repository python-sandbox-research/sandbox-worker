use sandbox_framework::code::source_code::SourceCode;
use sandbox_framework::execution::execution_job::ExecutionJob;

pub fn job(seed: u8, session: &str, step: i64) -> ExecutionJob {
    ExecutionJob {
        id: uuid::Uuid::new_v8([seed; 16]),
        session_id: session.into(),
        step_number: step,
        code: SourceCode {
            text: "raise RuntimeError('must never execute')\n".into(),
            language: "python".into(),
            version: "3.15".into(),
        },
    }
}
