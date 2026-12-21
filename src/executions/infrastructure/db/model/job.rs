use crate::executions::infrastructure::db::model::job_status::JobStatus;
use crate::executions::infrastructure::db::model::relation::Relation;
use sandbox_framework::code::source_code::SourceCode;
use sandbox_framework::execution::execution_job::ExecutionJob;
use sea_orm::entity::prelude::*;

#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "execution_inbox")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub id: Uuid,
    pub session_id: String,
    pub step_number: i64,
    pub code: String,
    pub language: String,
    pub version: String,
    pub status: JobStatus,
    pub failed_attempts: i32,
    pub available_at: TimeDateTimeWithTimeZone,
    pub replay_at: TimeDateTimeWithTimeZone,
    pub created_at: TimeDateTimeWithTimeZone,
    pub completed_at: Option<TimeDateTimeWithTimeZone>,
}

impl ActiveModelBehavior for ActiveModel {}

impl Model {
    pub fn into_job(self) -> ExecutionJob {
        ExecutionJob {
            id: self.id,
            session_id: self.session_id,
            step_number: self.step_number,
            code: SourceCode {
                text: self.code,
                language: self.language,
                version: self.version,
            },
        }
    }
}
