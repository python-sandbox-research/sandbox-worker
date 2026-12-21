use crate::executions::application::application_error::{ApplicationError, sandbox_error};
use crate::executions::application::ports::execution_store::ExecutionStore;
use crate::executions::application::ports::execution_transaction::ExecutionTransaction;
use crate::executions::application::session_snapshot::SessionSnapshot;
use crate::executions::domain::retry_policy;
use sandbox_framework::Sandbox;
use sandbox_framework::analysis::analyzer::Analyzer;
use sandbox_framework::execution::execution_result::ExecutionResult;
use sandbox_framework::execution::executor::Executor;
use sandbox_framework::session::session_controller::SessionController;
use uuid::Uuid;

pub struct ExecuteNextJob<S, A, C, E> {
    pub store: S,
    pub sandbox: Sandbox<A, C, E>,
}

impl<S: ExecutionStore, A: Analyzer, C: SessionController, E: Executor> ExecuteNextJob<S, A, C, E> {
    pub async fn execute(&self) -> Result<Option<Uuid>, ApplicationError> {
        // Claim the job to prevent concurrent execution by other workers
        let mut transaction = self.store.begin().await?;
        let Some((job, mut failures, lease)) = transaction.next_ready().await? else {
            return Ok(None);
        };
        // Skip session loading when no execution attempts remain
        let exhausted = retry_policy::exhausted(failures);
        let original = if exhausted {
            Ok(None)
        } else {
            transaction.load(&job.session_id).await
        };
        transaction.commit().await?;

        let attempt = async {
            // Handle session loading errors after committing the lease
            // so the job can be deferred on failure
            let original = original?;
            let mut updated = None;
            let result = if exhausted {
                ExecutionResult {
                    exit_code: 126,
                    stderr: "Worker execution attempts exhausted; outcome unknown".into(),
                    ..Default::default()
                }
            } else {
                let mut session = SessionSnapshot {
                    original: original.as_ref(),
                    updated: &mut updated,
                };
                self.sandbox
                    .execute(&mut session, &job)
                    .await
                    .map_err(sandbox_error)?
            };
            let mut transaction = self.store.begin().await?;
            transaction.complete(job.id, lease).await?;

            // Reject stale results if the session changed during execution
            if result.exit_code == 0
                && (original.is_some() || updated.is_some())
                && transaction.load(&job.session_id).await? != original
            {
                return Err(ApplicationError::Execution(
                    "Session changed during execution".into(),
                ));
            }
            if let Some(updated) = updated {
                transaction.save(&job.session_id, &updated).await?;
            }
            transaction.append_result(&job, &result).await?;
            transaction.commit().await
        }
        .await;

        // Infrastructure failures should not consume the job's retry budget
        if let Err(error) = attempt {
            let delay = match &error {
                ApplicationError::Repository(_) | ApplicationError::Transport(_) => 10,
                ApplicationError::AwaitingVm => return Ok(Some(job.id)),
                ApplicationError::LeaseLost(_) => return Err(error),
                ApplicationError::Execution(_) => {
                    let delay = retry_policy::retry_delay(failures);
                    failures += 1;
                    delay
                }
            };
            let mut transaction = self.store.begin().await?;
            transaction.defer(job.id, lease, failures, delay).await?;
            transaction.commit().await?;
            return Err(error);
        }
        Ok(Some(job.id))
    }
}
