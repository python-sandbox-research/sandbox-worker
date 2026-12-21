use crate::error::Error;
use sandbox_framework::execution::execution_result::ExecutionResult;
use serde::Deserialize;
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VmResult {
    execution_id: Uuid,
    attempt_id: Uuid,
    stdout: String,
    stderr: String,
    exit_code: i32,
}

impl VmResult {
    pub fn into_result(self, execution: Uuid, attempt: Uuid) -> Result<ExecutionResult, Error> {
        if self.execution_id != execution || self.attempt_id != attempt {
            return Err("VM reply does not match the execution attempt".into());
        }
        if [&self.stdout, &self.stderr]
            .iter()
            .any(|value| value.len() > 3 * 65536 || value.contains('\0'))
        {
            return Err("Invalid VM output".into());
        }
        Ok(ExecutionResult {
            stdout: self.stdout,
            stderr: self.stderr,
            exit_code: self.exit_code,
            ..Default::default()
        })
    }
}
