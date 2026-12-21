use crate::executions::infrastructure::db::after_seconds::after_seconds;
use crate::executions::infrastructure::db::model::blocked_step::BlockedStep;
use crate::executions::infrastructure::db::model::job::{Column, Entity};
use crate::executions::infrastructure::db::model::job_status::JobStatus;
use crate::executions::infrastructure::db::previous_step::previous_step;
use sea_orm::sea_query::{Expr, ExprTrait, LockBehavior, LockType, Query};
use sea_orm::{
    ColumnTrait, DatabaseConnection, DbErr, EntityTrait, FromQueryResult, QueryFilter, QueryOrder,
    QuerySelect, QueryTrait,
};

pub async fn claim_gap(db: &DatabaseConnection) -> Result<Option<BlockedStep>, DbErr> {
    let next = Entity::find()
        .select_only()
        .column(Column::Id)
        .filter(Column::Status.eq(JobStatus::Pending))
        .filter(Column::StepNumber.gt(1))
        .filter(Expr::col(Column::ReplayAt).lte(Expr::current_timestamp()))
        .filter(Expr::not_exists(previous_step()))
        .order_by_asc(Column::ReplayAt)
        .limit(1)
        .lock_with_behavior(LockType::Update, LockBehavior::SkipLocked)
        .into_query();

    let mut claim = Entity::update_many()
        .filter(Expr::col(Column::Id).eq(next))
        .col_expr(Column::ReplayAt, after_seconds(60))
        .into_query();

    claim.returning(Query::returning().columns([
        Column::Id,
        Column::SessionId,
        Column::StepNumber,
    ]));
    BlockedStep::find_by_statement(db.get_database_backend().build(&claim))
        .one(db)
        .await
}
