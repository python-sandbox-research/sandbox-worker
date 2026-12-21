use super::session_snapshot::SessionSnapshot;
use crate::application::ports::execution_store::ExecutionStore;
use crate::error::Error;
use crate::infrastructure::cryptography::fingerprint::fingerprint;
use crate::infrastructure::db::errors::inbox_error::InboxError;
use crate::infrastructure::db::model::job_status::JobStatus;
use crate::infrastructure::db::model::{job, receipt, result_outbox};
use crate::infrastructure::db::transaction::postgres_execution_transaction::PostgresExecutionTransaction;
use futures_util::TryStreamExt;
use sandbox_framework::execution::execution_job::ExecutionJob;
use sandbox_framework::session::{
    session_context::SessionContext, session_repository::SessionRepository,
};
use sea_orm::sea_query::{Expr, ExprTrait, Func, LockBehavior, LockType, OnConflict, Order, Query};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseConnection, DbErr, EntityTrait, FromQueryResult,
    QueryFilter, QueryOrder, QuerySelect, QueryTrait, Set, TransactionTrait,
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

        // Check after insertion so concurrent archival cannot hide a duplicate.
        let same_step = receipt::Column::SessionId
            .eq(&execution.session_id)
            .and(receipt::Column::StepNumber.eq(execution.step_number));
        let archived = receipt::Entity::find()
            .filter(receipt::Column::Id.eq(execution.id).or(same_step))
            .one(&tx)
            .await?;
        if let Some(saved) = archived {
            tx.rollback().await?;
            return if saved.id == execution.id
                && saved.session_id == execution.session_id
                && saved.step_number == execution.step_number
                && saved.fingerprint == fingerprint(&execution.code)
            {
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
        let tx = self.db.begin().await?;
        let finished_at = Func::coalesce([
            Expr::col(job::Column::CompletedAt),
            Expr::col(job::Column::CreatedAt),
        ]);
        let unpublished = Query::select()
            .column(result_outbox::Column::ExecutionId)
            .from(result_outbox::Entity)
            .and_where(
                Expr::col(result_outbox::Column::ExecutionId)
                    .equals((job::Entity, job::Column::Id)),
            )
            .to_owned();
        let expired = job::Entity::find()
            .select_only()
            .column(job::Column::Id)
            .filter(job::Column::Status.is_in([JobStatus::Completed, JobStatus::Skipped]))
            .filter(
                finished_at
                    .clone()
                    .lt(Expr::current_timestamp().sub(Expr::val("30 days").cast_as("interval"))),
            )
            .filter(Expr::not_exists(unpublished))
            .order_by(finished_at, Order::Asc)
            .limit(500)
            .lock_with_behavior(LockType::Update, LockBehavior::SkipLocked)
            .into_query();
        let mut remove = job::Entity::delete_many()
            .filter(job::Column::Id.in_subquery(expired))
            .into_query();
        remove.returning_all();
        let receipts = job::Model::find_by_statement(tx.get_database_backend().build(&remove))
            .stream(&tx)
            .await?
            .map_ok(|row| {
                let status = row.status;
                let job = row.into_job();
                receipt::ActiveModel {
                    id: Set(job.id),
                    session_id: Set(job.session_id),
                    step_number: Set(job.step_number),
                    status: Set(status),
                    fingerprint: Set(fingerprint(&job.code)),
                }
            })
            .try_collect::<Vec<_>>()
            .await?;
        let count = receipt::Entity::insert_many(receipts)
            .exec_without_returning(&tx)
            .await?;
        tx.commit().await?;
        Ok(count)
    }
}

impl ExecutionStore for Inbox {
    type Transaction = PostgresExecutionTransaction;

    fn session_snapshot<'a>(
        &self,
        original: Option<&'a SessionContext>,
        updated: &'a mut Option<SessionContext>,
    ) -> impl SessionRepository + 'a {
        SessionSnapshot { original, updated }
    }

    fn is_storage_error(&self, error: &Error) -> bool {
        error.is::<sea_orm::DbErr>()
    }

    async fn begin(&self) -> Result<Self::Transaction, Error> {
        Ok(PostgresExecutionTransaction {
            transaction: self.db.begin().await?,
        })
    }
}
