use crate::error::Error;
use crate::infrastructure::firecracker::launcher_client::LauncherClient;
use sandbox_framework::execution::execution_job::ExecutionJob;
use sandbox_framework::execution::execution_plan::ExecutionPlan;
use sandbox_framework::execution::execution_result::ExecutionResult;
use sandbox_framework::execution::executor::Executor;
use sandbox_framework::session::session_controller::SessionController;

pub struct FirecrackerExecutor {
    pub client: LauncherClient,
}

impl Executor for FirecrackerExecutor {
    async fn execute(
        &self,
        job: &ExecutionJob,
        plan: &ExecutionPlan,
        _: &impl SessionController,
    ) -> Result<ExecutionResult, Error> {
        if !plan.projection.is_empty() || !plan.policy.files.is_empty() {
            return Err("Guest state and file access are not supported yet".into());
        }
        let output = self.client.run(&job.code).await?;
        Ok(ExecutionResult {
            stdout: output.stdout,
            stderr: output.stderr,
            exit_code: output.exit_code,
            ..Default::default()
        })
    }
}
