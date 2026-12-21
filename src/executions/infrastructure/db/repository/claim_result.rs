use crate::executions::infrastructure::db::after_seconds::after_seconds;
use crate::executions::infrastructure::db::model::result_outbox::{Column, Entity, Model};
use sea_orm::sea_query::{
    Expr, ExprTrait, LockBehavior, LockType, Query, extension::postgres::PgExpr,
};
use sea_orm::{
    DatabaseConnection, DbErr, EntityTrait, QueryFilter, QueryOrder, QuerySelect, QueryTrait,
};

pub async fn claim_result(db: &DatabaseConnection) -> Result<Option<Model>, DbErr> {
    let key = Expr::Constant("session_id".into());
    let earlier = Query::select()
        .column(("earlier", Column::Sequence))
        .from_as(Entity, "earlier")
        .and_where(
            Expr::col(("earlier", Column::Payload))
                .cast_json_field(key.clone())
                .eq(Expr::col((Entity, Column::Payload)).cast_json_field(key)),
        )
        .and_where(
            Expr::col(("earlier", Column::Sequence)).lt(Expr::col((Entity, Column::Sequence))),
        )
        .to_owned();
    let next = Entity::find()
        .select_only()
        .column(Column::Sequence)
        .filter(Expr::col(Column::AvailableAt).lte(Expr::current_timestamp()))
        .filter(Expr::not_exists(earlier))
        .order_by_asc(Column::AvailableAt)
        .order_by_asc(Column::Sequence)
        .limit(1)
        .lock_with_behavior(LockType::Update, LockBehavior::SkipLocked)
        .into_query();
    Ok(Entity::update_many()
        .filter(Expr::col(Column::Sequence).eq(next))
        .col_expr(Column::AvailableAt, after_seconds(15))
        .exec_with_returning(db)
        .await?
        .pop())
}
