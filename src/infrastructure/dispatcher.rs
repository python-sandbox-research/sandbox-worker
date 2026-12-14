use crate::error::Error;
use crate::infrastructure::db::repository::inbox::Inbox;
use crate::infrastructure::db::repository::session_states::SessionStates;
use sandbox_framework::execution::process_execution::ProcessExecution;
use sandbox_framework::session::session_context::SessionContext;
use sea_orm::TransactionTrait;
use std::time::Duration;
use tokio::time::sleep;

pub struct Dispatcher {
    pub inbox: Inbox,
    pub process: ProcessExecution,
}

impl Dispatcher {
    pub async fn execute_next(&self) -> Result<Option<uuid::Uuid>, Error> {
        let tx = self.inbox.db.begin().await?;
        let Some(job) = self.inbox.next_ready(&tx).await? else {
            tx.rollback().await?;
            return Ok(None);
        };
        // shortcut: hold the row lock during mocks; use leased claims before long-running VM execution.
        let session = SessionContext {
            state: SessionStates::load(&tx, &job.session_id).await?,
            // shortcut: grant no rights until session policy provisioning is implemented.
            permissions: Default::default(),
        };
        let result = self.process.execute(&job, &session).await?;
        SessionStates::save(&tx, &job.session_id, &result.state).await?;
        self.inbox.complete(&tx, job.id, result.outcome).await?;
        tx.commit().await?;
        Ok(Some(job.id))
    }

    pub async fn run(&self) {
        loop {
            match self.execute_next().await {
                Ok(Some(id)) => println!("Mock execution completed: {id}"),
                Ok(None) => sleep(Duration::from_millis(200)).await,
                Err(error) => {
                    eprintln!("Execution remains pending; will retry: {error}");
                    sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }
}
