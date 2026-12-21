use crate::application::ports::execution_store::ExecutionStore;
use crate::error::Error;
use crate::infrastructure::db::errors::inbox_error::InboxError;
use crate::infrastructure::db::model::job;
use crate::infrastructure::db::model::job_status::JobStatus;
use crate::infrastructure::db::transaction::postgres_execution_transaction::PostgresExecutionTransaction;
use sandbox_framework::execution::execution_job::ExecutionJob;
use sea_orm::sea_query::OnConflict;
use sea_orm::{
    ConnectionTrait, DatabaseConnection, DbBackend, DbErr, EntityTrait, Set, Statement,
    TransactionTrait,
};

#[derive(Clone)]
pub struct Inbox {
    pub db: DatabaseConnection,
}

impl Inbox {
    pub async fn receive(&self, execution: &ExecutionJob) -> Result<(), InboxError> {
        let tx = self.db.begin().await?;
        let inserted = job::Entity::insert(job::ActiveModel {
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
        .exec_without_returning(&tx)
        .await?;
        if inserted == 0
            && let Some(saved) = job::Entity::find_by_id(execution.id).one(&tx).await?
        {
            return if saved.into_job() == *execution {
                Ok(())
            } else {
                Err(InboxError::Conflict)
            };
        }

        let lookup = Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT id = $1 AND session_id = $2 AND step_number = $3
                AND fingerprint = sha256(convert_to(
                    jsonb_build_array($4::text, $5::text, $6::text)::text, 'UTF8'
                )) AS matches
             FROM execution_receipts WHERE id = $1 OR (session_id = $2 AND step_number = $3)",
            [
                execution.id.into(),
                execution.session_id.clone().into(),
                execution.step_number.into(),
                execution.code.text.clone().into(),
                execution.code.language.clone().into(),
                execution.code.version.clone().into(),
            ],
        );
        let receipt = tx.query_one_raw(lookup).await?;
        if let Some(row) = receipt {
            tx.rollback().await?;
            return if row.try_get("", "matches")? {
                Ok(())
            } else {
                Err(InboxError::Conflict)
            };
        }
        if inserted == 0 {
            return Err(InboxError::Conflict);
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn archive(&self) -> Result<u64, DbErr> {
        Ok(self
            .db
            .execute_unprepared(include_str!("archive_inbox.sql"))
            .await?
            .rows_affected())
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
