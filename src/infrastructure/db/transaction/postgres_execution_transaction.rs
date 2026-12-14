use crate::application::ports::execution_transaction::ExecutionTransaction;
use crate::error::Error;
use crate::infrastructure::db::model::job;
use crate::infrastructure::db::model::job_status::JobStatus;
use crate::infrastructure::db::model::result_outbox;
use crate::infrastructure::db::repository::session_states::SessionStates;
use sandbox_framework::execution::execution_job::ExecutionJob;
use sandbox_framework::execution::execution_result::ExecutionResult;
use sandbox_framework::session::session_state::SessionState;
use sea_orm::sea_query::{Alias, Expr, ExprTrait, LockBehavior, LockType, Query};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, Condition, DatabaseTransaction, EntityTrait, QueryFilter,
    QueryOrder, QuerySelect, Set,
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

impl ExecutionTransaction for PostgresExecutionTransaction {
    async fn next_ready(&mut self) -> Result<Option<ExecutionJob>, Error> {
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
            .filter(
                Condition::any()
                    .add(job::Column::StepNumber.eq(1))
                    .add(Expr::exists(finished_predecessor)),
            )
            .order_by_asc(job::Column::Id);
        QuerySelect::query(&mut query).lock_with_tables_behavior(
            LockType::Update,
            [job::Entity],
            LockBehavior::SkipLocked,
        );
        Ok(query
            .one(&self.transaction)
            .await?
            .map(job::Model::into_job))
    }

    async fn load_state(&mut self, session_id: &str) -> Result<SessionState, Error> {
        SessionStates::load(&self.transaction, session_id).await
    }

    async fn save_state(&mut self, session_id: &str, state: &SessionState) -> Result<(), Error> {
        SessionStates::save(&self.transaction, session_id, state).await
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

    async fn rollback(self) -> Result<(), Error> {
        self.transaction.rollback().await?;
        Ok(())
    }
}
