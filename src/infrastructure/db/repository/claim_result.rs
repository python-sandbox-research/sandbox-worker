use crate::infrastructure::db::model::result_outbox::{Column, Entity, Model};
use sea_orm::sea_query::{Expr, ExprTrait, LockBehavior, LockType};
use sea_orm::{
    DatabaseConnection, DbErr, EntityTrait, QueryFilter, QueryOrder, QuerySelect, QueryTrait,
};

pub async fn claim_result(db: &DatabaseConnection) -> Result<Option<Model>, DbErr> {
    let next = Entity::find()
        .select_only()
        .column(Column::Sequence)
        .filter(Expr::col(Column::AvailableAt).lte(Expr::current_timestamp()))
        .filter(Expr::cust(
            "NOT EXISTS (
            SELECT 1 FROM result_outbox earlier
            WHERE earlier.payload->>'session_id' = result_outbox.payload->>'session_id'
              AND earlier.sequence < result_outbox.sequence
        )",
        ))
        .order_by_asc(Column::AvailableAt)
        .order_by_asc(Column::Sequence)
        .limit(1)
        .lock_with_behavior(LockType::Update, LockBehavior::SkipLocked)
        .into_query();
    Ok(Entity::update_many()
        .filter(Expr::col(Column::Sequence).eq(next))
        .col_expr(
            Column::AvailableAt,
            Expr::cust("clock_timestamp() + INTERVAL '15 seconds'"),
        )
        .exec_with_returning(db)
        .await?
        .pop())
}
