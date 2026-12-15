use sandbox_framework::execution::{
    execution_job::ExecutionJob, execution_plan::ExecutionPlan, execution_result::ExecutionResult,
    executor::Executor,
};
use sandbox_framework::session::session_controller::SessionController;
use sandbox_worker::error::Error;
use std::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering},
};

#[derive(Default)]
pub struct RecordingExecutor {
    pub jobs: Mutex<Vec<ExecutionJob>>,
    pub fail: AtomicBool,
    pub plans: Mutex<Vec<ExecutionPlan>>,
    pub result: ExecutionResult,
}

impl Executor for &RecordingExecutor {
    async fn execute(
        &self,
        job: &ExecutionJob,
        plan: &ExecutionPlan,
        _: &impl SessionController,
    ) -> Result<ExecutionResult, Error> {
        if self.fail.load(Ordering::SeqCst) {
            return Err(std::io::Error::other("executor unavailable").into());
        }
        self.jobs.lock().unwrap().push(job.clone());
        self.plans.lock().unwrap().push(plan.clone());
        Ok(self.result.clone())
    }
}
