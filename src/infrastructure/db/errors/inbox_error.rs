use sea_orm::DbErr;
use std::fmt;

#[derive(Debug)]
pub enum InboxError {
    Conflict,
    Database(DbErr),
}

impl From<DbErr> for InboxError {
    fn from(error: DbErr) -> Self {
        Self::Database(error)
    }
}

impl fmt::Display for InboxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Conflict => {
                f.write_str("message conflicts with an existing execution or session step")
            }
            Self::Database(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for InboxError {}
