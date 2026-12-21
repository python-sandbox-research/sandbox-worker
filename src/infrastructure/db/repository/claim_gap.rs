use crate::infrastructure::db::model::job::{Column, Entity, Model};
use crate::infrastructure::db::model::job_status::JobStatus;
use sea_orm::sea_query::{Expr, ExprTrait, LockBehavior, LockType};
use sea_orm::{
    ColumnTrait, DatabaseConnection, DbErr, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
    QueryTrait,
};

pub async fn claim_gap(db: &DatabaseConnection) -> Result<Option<Model>, DbErr> {
    let next = Entity::find()
        .select_only()
        .column(Column::Id)
        .filter(Column::Status.eq(JobStatus::Pending))
        .filter(Column::StepNumber.gt(1))
        .filter(Expr::col(Column::ReplayAt).lte(Expr::current_timestamp()))
        .filter(Expr::cust(
            "NOT EXISTS (
            SELECT 1 FROM execution_inbox previous
            WHERE previous.session_id = execution_inbox.session_id
              AND previous.step_number = execution_inbox.step_number - 1
        )",
        ))
        .order_by_asc(Column::ReplayAt)
        .limit(1)
        .lock_with_behavior(LockType::Update, LockBehavior::SkipLocked)
        .into_query();
    Ok(Entity::update_many()
        .filter(Expr::col(Column::Id).eq(next))
        .col_expr(
            Column::ReplayAt,
            Expr::cust("clock_timestamp() + INTERVAL '1 minute'"),
        )
        .exec_with_returning(db)
        .await?
        .pop())
}
