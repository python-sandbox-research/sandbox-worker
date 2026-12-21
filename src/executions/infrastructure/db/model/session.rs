use crate::executions::infrastructure::db::model::relation::Relation;
use sea_orm::entity::prelude::*;

#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "session_states")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub session_id: String,
    pub state: Json,
    pub permissions: Json,
}

impl ActiveModelBehavior for ActiveModel {}
