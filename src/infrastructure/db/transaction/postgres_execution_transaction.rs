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
use sea_orm::entity::prelude::TimeDateTimeWithTimeZone;
use sea_orm::sea_query::{Alias, Expr, ExprTrait, LockBehavior, LockType, Query};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, Condition, DatabaseTransaction, EntityTrait, QueryFilter,
    QueryOrder, QuerySelect, QueryTrait, Set,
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
    type Lease = TimeDateTimeWithTimeZone;

    async fn next_ready(&mut self) -> Result<Option<(ExecutionJob, i32, Self::Lease)>, Error> {
        let previous = Alias::new("previous");
        let finished_predecessor = Query::select()
            .expr(Expr::val(1))
            .from_as(Alias::new("execution_steps"), previous.clone())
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
        let next = job::Entity::find()
            .select_only()
            .column(job::Column::Id)
            .filter(job::Column::Status.eq(JobStatus::Pending))
            .filter(Expr::col(job::Column::AvailableAt).lte(Expr::current_timestamp()))
            .filter(
                Condition::any()
                    .add(job::Column::StepNumber.eq(1))
                    .add(Expr::exists(finished_predecessor)),
            )
            .order_by_asc(job::Column::AvailableAt)
            .order_by_asc(job::Column::Id)
            .limit(1)
            .lock_with_behavior(LockType::Update, LockBehavior::SkipLocked)
            .into_query();
        let lease = Expr::cust("clock_timestamp() + INTERVAL '60 seconds'");
        let claimed = job::Entity::update_many()
            .filter(Expr::col(job::Column::Id).eq(next))
            .col_expr(job::Column::AvailableAt, lease)
            .exec_with_returning(&self.transaction)
            .await?
            .pop();
        Ok(claimed.map(|row| {
            let (failures, lease) = (row.failed_attempts, row.available_at);
            (row.into_job(), failures, lease)
        }))
    }

    async fn defer(
        &mut self,
        id: Uuid,
        lease: Self::Lease,
        failures: i32,
        delay_seconds: i32,
    ) -> Result<(), Error> {
        let available_at = Expr::cust("clock_timestamp()")
            .add(Expr::val(delay_seconds).mul(Expr::cust("INTERVAL '1 second'")));
        let updated = job::Entity::update_many()
            .filter(job::Column::Id.eq(id))
            .filter(job::Column::AvailableAt.eq(lease))
            .filter(Expr::col(job::Column::AvailableAt).gt(Expr::cust("clock_timestamp()")))
            .filter(job::Column::Status.eq(JobStatus::Pending))
            .col_expr(job::Column::FailedAttempts, Expr::value(failures))
            .col_expr(job::Column::AvailableAt, available_at)
            .exec(&self.transaction)
            .await?;
        if updated.rows_affected != 1 {
            return Err(format!("Lost lease for job {id}").into());
        }
        Ok(())
    }

    async fn complete(&mut self, id: Uuid, lease: Self::Lease) -> Result<(), Error> {
        let updated = job::Entity::update_many()
            .filter(job::Column::Id.eq(id))
            .filter(job::Column::AvailableAt.eq(lease))
            .filter(Expr::col(job::Column::AvailableAt).gt(Expr::cust("clock_timestamp()")))
            .filter(job::Column::Status.eq(JobStatus::Pending))
            .col_expr(job::Column::Status, Expr::value(JobStatus::Completed))
            .col_expr(job::Column::CompletedAt, Expr::current_timestamp())
            .exec(&self.transaction)
            .await?;
        if updated.rows_affected != 1 {
            return Err(format!("Lost lease for job {id}").into());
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
