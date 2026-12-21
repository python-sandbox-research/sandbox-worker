use crate::executions::application::application_error::ApplicationError;
use crate::executions::application::ports::execution_transaction::ExecutionTransaction;
use crate::executions::infrastructure::db::after_seconds::after_seconds;
use crate::executions::infrastructure::db::model::job::{Column, Entity};
use crate::executions::infrastructure::db::model::job_status::JobStatus;
use crate::executions::infrastructure::db::model::{result_outbox, session};
use crate::executions::infrastructure::db::previous_step::previous_step;
use crate::executions::infrastructure::messaging::dto::execution_finished::ExecutionFinished;
use sandbox_framework::execution::execution_job::ExecutionJob;
use sandbox_framework::execution::execution_result::ExecutionResult;
use sandbox_framework::session::session_context::SessionContext;
use sea_orm::entity::prelude::TimeDateTimeWithTimeZone;
use sea_orm::sea_query::{Expr, ExprTrait, Func, LockBehavior, LockType, OnConflict};
use sea_orm::{
    ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
    QueryTrait, Set, UpdateMany,
};
use uuid::Uuid;

pub struct PostgresExecutionTransaction {
    pub transaction: DatabaseTransaction,
}

impl PostgresExecutionTransaction {
    async fn update_leased(
        &self,
        id: Uuid,
        lease: TimeDateTimeWithTimeZone,
        update: UpdateMany<Entity>,
    ) -> Result<(), ApplicationError> {
        let updated = update
            .filter(Column::Id.eq(id))
            .filter(Column::AvailableAt.eq(lease))
            .filter(Expr::col(Column::AvailableAt).gt(Func::cust("clock_timestamp")))
            .filter(Column::Status.eq(JobStatus::Pending))
            .exec(&self.transaction)
            .await?;
        if updated.rows_affected != 1 {
            return Err(ApplicationError::LeaseLost(id));
        }
        Ok(())
    }
}

impl ExecutionTransaction for PostgresExecutionTransaction {
    type Lease = TimeDateTimeWithTimeZone;

    async fn next_ready(
        &mut self,
    ) -> Result<Option<(ExecutionJob, i32, Self::Lease)>, ApplicationError> {
        let mut previous = previous_step();
        previous
            .and_where(Expr::col(Column::Status).is_in([JobStatus::Completed, JobStatus::Skipped]));
        let next = Entity::find()
            .select_only()
            .column(Column::Id)
            .filter(Column::Status.eq(JobStatus::Pending))
            .filter(Expr::col(Column::AvailableAt).lte(Expr::current_timestamp()))
            .filter(Column::StepNumber.eq(1).or(Expr::exists(previous)))
            .order_by_asc(Column::AvailableAt)
            .order_by_asc(Column::Id)
            .limit(1)
            .lock_with_behavior(LockType::Update, LockBehavior::SkipLocked)
            .into_query();
        let claimed = Entity::update_many()
            .filter(Expr::col(Column::Id).eq(next))
            .col_expr(Column::AvailableAt, after_seconds(60))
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
    ) -> Result<(), ApplicationError> {
        let update = Entity::update_many()
            .col_expr(Column::FailedAttempts, Expr::value(failures))
            .col_expr(Column::AvailableAt, after_seconds(delay_seconds));
        self.update_leased(id, lease, update).await
    }

    async fn complete(&mut self, id: Uuid, lease: Self::Lease) -> Result<(), ApplicationError> {
        let update = Entity::update_many()
            .col_expr(Column::Status, Expr::value(JobStatus::Completed))
            .col_expr(Column::CompletedAt, Expr::current_timestamp());
        self.update_leased(id, lease, update).await
    }

    async fn append_result(
        &mut self,
        job: &ExecutionJob,
        result: &ExecutionResult,
    ) -> Result<(), ApplicationError> {
        result_outbox::Entity::insert(result_outbox::ActiveModel {
            execution_id: Set(job.id),
            payload: Set(serde_json::to_value(ExecutionFinished {
                execution_id: job.id,
                session_id: &job.session_id,
                step_number: job.step_number,
                stdout: &result.stdout,
                stderr: &result.stderr,
                exit_code: result.exit_code,
            })?),
            ..Default::default()
        })
        .exec_without_returning(&self.transaction)
        .await?;
        Ok(())
    }

    async fn commit(self) -> Result<(), ApplicationError> {
        self.transaction.commit().await?;
        Ok(())
    }

    async fn load(&mut self, session_id: &str) -> Result<Option<SessionContext>, ApplicationError> {
        let stored = session::Entity::find_by_id(session_id)
            .lock_exclusive()
            .one(&self.transaction)
            .await?;
        stored
            .map(|row| {
                Ok(SessionContext {
                    state: serde_json::from_value(row.state)?,
                    permissions: serde_json::from_value(row.permissions)?,
                })
            })
            .transpose()
    }

    async fn save(
        &mut self,
        session_id: &str,
        session: &SessionContext,
    ) -> Result<(), ApplicationError> {
        session::Entity::insert(session::ActiveModel {
            session_id: Set(session_id.into()),
            state: Set(serde_json::to_value(&session.state)?),
            permissions: Set(serde_json::to_value(&session.permissions)?),
        })
        .on_conflict(
            OnConflict::column(session::Column::SessionId)
                .update_columns([session::Column::State, session::Column::Permissions])
                .to_owned(),
        )
        .exec_without_returning(&self.transaction)
        .await?;
        Ok(())
    }
}
