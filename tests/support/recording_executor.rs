use sandbox_framework::execution::{
    execution_job::ExecutionJob, execution_outcome::ExecutionOutcome,
    execution_plan::ExecutionPlan, execution_result::ExecutionResult, executor::Executor,
};
use sandbox_framework::port_future::PortFuture;
use sandbox_framework::session::session_controller::SessionController;
use sandbox_worker::error::Error;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

#[derive(Clone, Default)]
pub struct RecordingExecutor {
    pub jobs: Arc<Mutex<Vec<ExecutionJob>>>,
    pub fail: Arc<AtomicBool>,
}

impl Executor for RecordingExecutor {
    fn execute<'a>(
        &'a self,
        job: &'a ExecutionJob,
        plan: &'a ExecutionPlan,
        _: &'a dyn SessionController,
    ) -> PortFuture<'a, Result<ExecutionResult, Error>> {
        Box::pin(async move {
            if self.fail.load(Ordering::SeqCst) {
                return Err(std::io::Error::other("executor unavailable").into());
            }
            self.jobs.lock().unwrap().push(job.clone());
            Ok(ExecutionResult {
                outcome: ExecutionOutcome::Mocked,
                projection: plan.projection.clone(),
                retained_keys: Default::default(),
            })
        })
    }
}
