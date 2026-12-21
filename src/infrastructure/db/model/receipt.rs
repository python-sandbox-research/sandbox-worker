use super::job_status::JobStatus;
use super::relation::Relation;
use sea_orm::entity::prelude::*;

#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "execution_receipts")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub id: Uuid,
    pub session_id: String,
    pub step_number: i64,
    pub status: JobStatus,
    pub fingerprint: Vec<u8>,
}

impl ActiveModelBehavior for ActiveModel {}
