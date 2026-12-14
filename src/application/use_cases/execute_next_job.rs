use crate::application::ports::execution_store::ExecutionStore;
use crate::application::ports::execution_transaction::ExecutionTransaction;
use crate::error::Error;
use sandbox_framework::analysis::analyzer::Analyzer;
use sandbox_framework::execution::executor::Executor;
use sandbox_framework::session::session_context::SessionContext;
use sandbox_framework::session::session_controller::SessionController;
use uuid::Uuid;

pub struct ExecuteNextJob<S, A, C, E> {
    store: S,
    analyzer: A,
    controller: C,
    executor: E,
}

impl<S: ExecutionStore, A: Analyzer, C: SessionController, E: Executor> ExecuteNextJob<S, A, C, E> {
    pub fn new(store: S, analyzer: A, controller: C, executor: E) -> Self {
        Self {
            store,
            analyzer,
            controller,
            executor,
        }
    }

    pub async fn execute(&self) -> Result<Option<Uuid>, Error> {
        let mut transaction = self.store.begin().await?;
        let Some(job) = transaction.next_ready().await? else {
            transaction.rollback().await?;
            return Ok(None);
        };

        let session = SessionContext {
            state: transaction.load_state(&job.session_id).await?,
            permissions: Default::default(),
        };
        let analysis = self.analyzer.analyze(&job.code).await?;
        let plan = self.controller.prepare(&session, &analysis)?;
        let result = self.executor.execute(&job, &plan, &self.controller).await?;
        let changes = self.controller.validate_result(&session, &plan, &result)?;
        let state = self.controller.apply_changes(&session, changes)?;

        transaction.save_state(&job.session_id, &state).await?;
        transaction.complete(job.id).await?;
        transaction.commit().await?;
        Ok(Some(job.id))
    }
}
