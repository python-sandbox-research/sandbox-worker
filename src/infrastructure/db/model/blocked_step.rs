use sea_orm::FromQueryResult;
use uuid::Uuid;

#[derive(FromQueryResult)]
pub struct BlockedStep {
    pub id: Uuid,
    pub session_id: String,
    pub step_number: i64,
}
