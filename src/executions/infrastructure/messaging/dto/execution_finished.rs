use serde::Serialize;
use uuid::Uuid;

#[derive(Serialize)]
pub struct ExecutionFinished<'a> {
    pub execution_id: Uuid,
    pub session_id: &'a str,
    pub step_number: i64,
    pub stdout: &'a str,
    pub stderr: &'a str,
    pub exit_code: i32,
}
