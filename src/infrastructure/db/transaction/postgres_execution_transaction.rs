use crate::application::ports::execution_transaction::ExecutionTransaction;
use crate::error::Error;
use crate::infrastructure::db::model::job;
use crate::infrastructure::db::model::job_status::JobStatus;
use crate::infrastructure::db::model::result_outbox;
use crate::infrastructure::db::repository::session_states::SessionStates;
use sandbox_framework::execution::execution_job::ExecutionJob;
use sandbox_framework::execution::execution_result::ExecutionResult;
use sandbox_framework::session::{
    session_context::SessionContext, session_repository::SessionRepository,
};
use sea_orm::sea_query::{Alias, Expr, ExprTrait, LockBehavior, LockType, Query};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, Condition, ConnectionTrait, DatabaseTransaction, EntityTrait,
    QueryFilter, QueryOrder, QuerySelect, Set,
};
use uuid::Uuid;

pub struct PostgresExecutionTransaction {
    transaction: DatabaseTransaction,
}

impl PostgresExecutionTransaction {
    pub fn new(transaction: DatabaseTransaction) -> Self {
        Self { transaction }
    }
}

impl SessionRepository for PostgresExecutionTransaction {
    async fn load(&mut self, session_id: &str) -> Result<Option<SessionContext>, Error> {
        SessionStates::load(&self.transaction, session_id).await
    }

    async fn save(&mut self, session_id: &str, session: &SessionContext) -> Result<(), Error> {
        SessionStates::save(&self.transaction, session_id, session).await
    }
}

impl ExecutionTransaction for PostgresExecutionTransaction {
    async fn next_ready(&mut self) -> Result<Option<(ExecutionJob, i32)>, Error> {
        let previous = Alias::new("previous");
        let finished_predecessor = Query::select()
            .expr(Expr::val(1))
            .from_as(job::Entity, previous.clone())
            .and_where(
                Expr::col((previous.clone(), job::Column::SessionId))
                    .equals((job::Entity, job::Column::SessionId)),
            )
            .and_where(
                Expr::col((previous.clone(), job::Column::StepNumber)).eq(Expr::col((
                    job::Entity,
                    job::Column::StepNumber,
                ))
                .sub(1)),
            )
            .and_where(
                Expr::col((previous, job::Column::Status))
                    .is_in([JobStatus::Completed, JobStatus::Skipped]),
            )
            .to_owned();
        let mut query = job::Entity::find()
            .filter(job::Column::Status.eq(JobStatus::Pending))
            .filter(Expr::col(job::Column::AvailableAt).lte(Expr::current_timestamp()))
            .filter(
                Condition::any()
                    .add(job::Column::StepNumber.eq(1))
                    .add(Expr::exists(finished_predecessor)),
            )
            .order_by_asc(job::Column::AvailableAt)
            .order_by_asc(job::Column::Id);
        QuerySelect::query(&mut query).lock_with_tables_behavior(
            LockType::Update,
            [job::Entity],
            LockBehavior::SkipLocked,
        );
        let Some(row) = query.one(&self.transaction).await? else {
            return Ok(None);
        };
        // Rollback must undo session writes without releasing the inbox lock.
        self.transaction
            .execute_unprepared("SAVEPOINT attempt")
            .await?;
        let failures = row.failed_attempts;
        Ok(Some((row.into_job(), failures)))
    }

    async fn defer(&mut self, id: Uuid, failures: i32, delay_seconds: i32) -> Result<(), Error> {
        self.transaction
            .execute_unprepared("ROLLBACK TO SAVEPOINT attempt")
            .await?;
        let available_at = Expr::cust("clock_timestamp()")
            .add(Expr::val(delay_seconds).mul(Expr::cust("INTERVAL '1 second'")));
        job::Entity::update_many()
            .filter(job::Column::Id.eq(id))
            .col_expr(job::Column::FailedAttempts, Expr::value(failures))
            .col_expr(job::Column::AvailableAt, available_at)
            .exec(&self.transaction)
            .await?;
        Ok(())
    }

    async fn complete(&mut self, id: Uuid) -> Result<(), Error> {
        let updated = job::Entity::update_many()
            .filter(job::Column::Id.eq(id))
            .filter(job::Column::Status.eq(JobStatus::Pending))
            .col_expr(job::Column::Status, Expr::value(JobStatus::Completed))
            .exec(&self.transaction)
            .await?;
        if updated.rows_affected != 1 {
            return Err(format!("No pending job with ID {id}").into());
        }
        Ok(())
    }

    async fn append_result(
        &mut self,
        job: &ExecutionJob,
        result: &ExecutionResult,
    ) -> Result<(), Error> {
        result_outbox::ActiveModel {
            execution_id: Set(job.id),
            payload: Set(serde_json::json!({
                "execution_id": job.id,
                "session_id": job.session_id,
                "step_number": job.step_number,
                "stdout": result.stdout,
                "stderr": result.stderr,
                "exit_code": result.exit_code,
            })),
            ..Default::default()
        }
        .insert(&self.transaction)
        .await?;
        Ok(())
    }

    async fn commit(self) -> Result<(), Error> {
        self.transaction.commit().await?;
        Ok(())
    }
}
