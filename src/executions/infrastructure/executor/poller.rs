use crate::error::Error;
use crate::executions::application::ports::execution_store::ExecutionStore;
use crate::executions::application::use_cases::execute_next_job::ExecuteNextJob;
use crate::shutdown::Shutdown;
use lapin::ConnectionStatus;
use sandbox_framework::analysis::analyzer::Analyzer;
use sandbox_framework::execution::executor::Executor;
use sandbox_framework::session::session_controller::SessionController;
use std::time::Duration;

pub async fn run_executor<S: ExecutionStore, A: Analyzer, C: SessionController, E: Executor>(
    execute_next: &ExecuteNextJob<S, A, C, E>,
    status: &ConnectionStatus,
    stop: &mut Shutdown,
) -> Result<(), Error> {
    let mut delay = Duration::ZERO;
    while !stop.during(delay).await {
        if !status.connected() {
            return Err("VM connection closed".into());
        }
        delay = match execute_next.execute().await {
            Ok(Some(_)) => Duration::ZERO,
            Ok(None) => Duration::from_millis(200),
            Err(error) => {
                eprintln!("Execution failed: {error}");
                Duration::from_millis(200)
            }
        };
    }
    Ok(())
}
