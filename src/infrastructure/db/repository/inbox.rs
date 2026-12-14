use crate::infrastructure::db::errors::inbox_error::InboxError;
use crate::infrastructure::db::model::job;
use sandbox_framework::execution::execution_job::ExecutionJob;
use sandbox_framework::execution::execution_outcome::ExecutionOutcome;
use sea_orm::sea_query::{Alias, Expr, ExprTrait, LockBehavior, LockType, OnConflict, Query};
use sea_orm::{
    ColumnTrait, Condition, DatabaseConnection, DatabaseTransaction, DbErr, EntityTrait,
    QueryFilter, QueryOrder, QuerySelect, Set,
};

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
            code: Set(execution.code.clone()),
            language: Set(execution.language.clone()),
            version: Set(execution.version.clone()),
            status: Set("pending".into()),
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

    pub async fn next_ready(
        &self,
        tx: &DatabaseTransaction,
    ) -> Result<Option<ExecutionJob>, DbErr> {
        let previous = Alias::new("previous");
        let completed_predecessor = Query::select()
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
            .and_where(Expr::col((previous, job::Column::Status)).eq("mocked"))
            .to_owned();
        let mut query = job::Entity::find()
            .filter(job::Column::Status.eq("pending"))
            .filter(
                Condition::any()
                    .add(job::Column::StepNumber.eq(1))
                    .add(Expr::exists(completed_predecessor)),
            )
            .order_by_asc(job::Column::Id);
        QuerySelect::query(&mut query).lock_with_tables_behavior(
            LockType::Update,
            [job::Entity],
            LockBehavior::SkipLocked,
        );
        Ok(query.one(tx).await?.map(job::Model::into_job))
    }

    pub async fn complete(
        &self,
        tx: &DatabaseTransaction,
        id: uuid::Uuid,
        outcome: ExecutionOutcome,
    ) -> Result<(), DbErr> {
        let status = match outcome {
            ExecutionOutcome::Mocked => "mocked",
        };
        job::Entity::update_many()
            .filter(job::Column::Id.eq(id))
            .col_expr(job::Column::Status, Expr::value(status))
            .exec(tx)
            .await?;
        Ok(())
    }
}
