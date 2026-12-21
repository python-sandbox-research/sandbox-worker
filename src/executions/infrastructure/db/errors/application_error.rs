use crate::executions::application::application_error::ApplicationError;
use sea_orm::DbErr;

impl From<DbErr> for ApplicationError {
    fn from(error: DbErr) -> Self {
        Self::Repository(error.into())
    }
}

impl From<serde_json::Error> for ApplicationError {
    fn from(error: serde_json::Error) -> Self {
        Self::Execution(error.into())
    }
}
