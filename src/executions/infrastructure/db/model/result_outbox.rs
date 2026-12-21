use crate::executions::infrastructure::db::model::relation::Relation;
use sea_orm::entity::prelude::*;

#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "result_outbox")]
pub struct Model {
    #[sea_orm(primary_key)]
    pub sequence: i64,
    pub execution_id: Uuid,
    pub payload: Json,
    pub available_at: TimeDateTimeWithTimeZone,
}

impl ActiveModelBehavior for ActiveModel {}
