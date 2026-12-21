use crate::application::ports::execution_store::ExecutionStore;
use crate::error::Error;
use crate::infrastructure::db::errors::inbox_error::InboxError;
use crate::infrastructure::db::model::job;
use crate::infrastructure::db::model::job_status::JobStatus;
use crate::infrastructure::db::transaction::postgres_execution_transaction::PostgresExecutionTransaction;
use sandbox_framework::execution::execution_job::ExecutionJob;
use sea_orm::sea_query::OnConflict;
use sea_orm::{DatabaseConnection, EntityTrait, Set, TransactionTrait};

#[derive(Clone)]
pub struct Inbox {
    pub db: DatabaseConnection,
}

impl Inbox {
    pub async fn receive(&self, execution: &ExecutionJob) -> Result<(), InboxError> {
        job::Entity::insert(job::ActiveModel {
            id: Set(execution.id),
            session_id: Set(execution.session_id.clone()),
            step_number: Set(execution.step_number),
            code: Set(execution.code.text.clone()),
            language: Set(execution.code.language.clone()),
            version: Set(execution.code.version.clone()),
            status: Set(JobStatus::Pending),
            ..Default::default()
        })
        .on_conflict(OnConflict::new().do_nothing().to_owned())
        .exec_without_returning(&self.db)
        .await?;
        let saved = job::Entity::find_by_id(execution.id).one(&self.db).await?;
        if saved.map(job::Model::into_job).as_ref() != Some(execution) {
            return Err(InboxError::Conflict);
        }
        Ok(())
    }
}

impl ExecutionStore for Inbox {
    type Transaction = PostgresExecutionTransaction;

    fn is_storage_error(&self, error: &Error) -> bool {
        error.is::<sea_orm::DbErr>()
    }

    async fn begin(&self) -> Result<Self::Transaction, Error> {
        Ok(PostgresExecutionTransaction::new(self.db.begin().await?))
    }
}
