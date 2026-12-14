use crate::error::Error;
use sandbox_framework::execution::execution_job::ExecutionJob;
use sandbox_framework::execution::execution_outcome::ExecutionOutcome;
use sandbox_framework::execution::executor::Executor;
use sandbox_framework::execution::{
    execution_plan::ExecutionPlan, execution_result::ExecutionResult,
};
use sandbox_framework::port_future::PortFuture;
use sandbox_framework::session::session_controller::SessionController;

pub struct MockExecutor;

impl Executor for MockExecutor {
    fn execute<'a>(
        &'a self,
        job: &'a ExecutionJob,
        plan: &'a ExecutionPlan,
        _: &'a dyn SessionController,
    ) -> PortFuture<'a, Result<ExecutionResult, Error>> {
        Box::pin(async move {
            println!(
                "Mock executor received code: execution={} language={} version={} bytes={}",
                job.id,
                job.language,
                job.version,
                job.code.len()
            );
            Ok(ExecutionResult {
                outcome: ExecutionOutcome::Mocked,
                projection: plan.projection.clone(),
                retained_keys: Default::default(),
            })
        })
    }
}
