use super::session_snapshot::SessionSnapshot;
use crate::application::ports::execution_store::ExecutionStore;
use crate::application::ports::execution_transaction::ExecutionTransaction;
use crate::error::Error;
use sandbox_framework::Sandbox;
use sandbox_framework::analysis::analyzer::Analyzer;
use sandbox_framework::execution::execution_result::ExecutionResult;
use sandbox_framework::execution::executor::Executor;
use sandbox_framework::session::session_controller::SessionController;
use sandbox_framework::session::session_repository::SessionRepository;
use uuid::Uuid;

const RETRY_DELAYS: [i32; 4] = [2, 10, 30, 120];

pub struct ExecuteNextJob<S, A, C, E> {
    pub store: S,
    pub sandbox: Sandbox<A, C, E>,
}

impl<S: ExecutionStore, A: Analyzer, C: SessionController, E: Executor> ExecuteNextJob<S, A, C, E> {
    pub async fn execute(&self) -> Result<Option<Uuid>, Error> {
        let mut transaction = self.store.begin().await?;
        let Some((job, mut failures, lease)) = transaction.next_ready().await? else {
            return Ok(None);
        };
        transaction.commit().await?;

        let attempt = async {
            let mut session = SessionSnapshot::default();
            let result = if failures as usize > RETRY_DELAYS.len() {
                ExecutionResult {
                    exit_code: 126,
                    stderr: "Worker execution attempts exhausted; outcome unknown".into(),
                    ..Default::default()
                }
            } else {
                let mut read = self.store.begin().await?;
                session.original = read.load(&job.session_id).await?;
                read.commit().await?;
                self.sandbox.execute(&mut session, &job).await?
            };
            let mut transaction = self.store.begin().await?;
            transaction.complete(job.id, lease).await?;
            if let Some(updated) = session.updated {
                if transaction.load(&job.session_id).await? != session.original {
                    return Err("Session changed during execution".into());
                }
                transaction.save(&job.session_id, &updated).await?;
            }
            transaction.append_result(&job, &result).await?;
            transaction.commit().await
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
            let mut transaction = self.store.begin().await?;
            transaction.defer(job.id, lease, failures, delay).await?;
            transaction.commit().await?;
            return Err(format!("{}: {error}", job.id).into());
        }
        Ok(Some(job.id))
    }
}
