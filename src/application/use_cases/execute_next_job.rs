use crate::application::ports::execution_store::ExecutionStore;
use crate::application::ports::execution_transaction::ExecutionTransaction;
use crate::error::Error;
use sandbox_framework::Sandbox;
use sandbox_framework::analysis::analyzer::Analyzer;
use sandbox_framework::execution::executor::Executor;
use sandbox_framework::session::session_controller::SessionController;
use uuid::Uuid;

pub struct ExecuteNextJob<S, A, C, E> {
    pub store: S,
    pub sandbox: Sandbox<A, C, E>,
}

impl<S: ExecutionStore, A: Analyzer, C: SessionController, E: Executor> ExecuteNextJob<S, A, C, E> {
    pub async fn execute(&self) -> Result<Option<Uuid>, Error> {
        let mut transaction = self.store.begin().await?;
        let Some(job) = transaction.next_ready().await? else {
            return Ok(None);
        };
        let result = self.sandbox.execute(&mut transaction, &job).await?;
        transaction.complete(job.id).await?;
        transaction.append_result(&job, &result).await?;
        transaction.commit().await?;
        Ok(Some(job.id))
    }
}
