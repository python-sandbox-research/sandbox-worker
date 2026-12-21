use crate::application::ports::execution_store::ExecutionStore;
use crate::application::ports::execution_transaction::ExecutionTransaction;
use crate::error::Error;
use sandbox_framework::Sandbox;
use sandbox_framework::analysis::analyzer::Analyzer;
use sandbox_framework::execution::execution_result::ExecutionResult;
use sandbox_framework::execution::executor::Executor;
use sandbox_framework::session::session_controller::SessionController;
use uuid::Uuid;

const RETRY_DELAYS: [i32; 4] = [2, 10, 30, 120];

pub struct ExecuteNextJob<S, A, C, E> {
    pub store: S,
    pub sandbox: Sandbox<A, C, E>,
}

impl<S: ExecutionStore, A: Analyzer, C: SessionController, E: Executor> ExecuteNextJob<S, A, C, E> {
    pub async fn execute(&self) -> Result<Option<Uuid>, Error> {
        let mut transaction = self.store.begin().await?;
        let Some((job, mut failures)) = transaction.next_ready().await? else {
            return Ok(None);
        };
        let attempt = async {
            let result = if failures as usize > RETRY_DELAYS.len() {
                ExecutionResult {
                    exit_code: 126,
                    stderr: "Worker execution attempts exhausted; outcome unknown".into(),
                    ..Default::default()
                }
            } else {
                self.sandbox.execute(&mut transaction, &job).await?
            };
            transaction.complete(job.id).await?;
            transaction.append_result(&job, &result).await
        }
        .await;
        if let Err(error) = attempt {
            let delay = if self.store.is_storage_error(&error) {
                10
            } else {
                failures += 1;
                RETRY_DELAYS
                    .get((failures - 1) as usize)
                    .copied()
                    .unwrap_or(0)
            };
            transaction.defer(job.id, failures, delay).await?;
            transaction.commit().await?;
            return Err(format!("{}: {error}", job.id).into());
        }
        transaction.commit().await?;
        Ok(Some(job.id))
    }
}
