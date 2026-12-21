use crate::error::Error;
use std::fmt;
use uuid::Uuid;

#[derive(Debug)]
pub enum ApplicationError {
    Repository(Error),
    Transport(Error),
    Execution(Error),
    LeaseLost(Uuid),
}

impl fmt::Display for ApplicationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Repository(e) => write!(f, "Repository error: {e}"),
            Self::Transport(e) => write!(f, "Transport error: {e}"),
            Self::Execution(e) => write!(f, "Execution error: {e}"),
            Self::LeaseLost(id) => write!(f, "Lost lease for job {id}"),
        }
    }
}

impl std::error::Error for ApplicationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Repository(e) | Self::Transport(e) | Self::Execution(e) => Some(e.as_ref()),
            Self::LeaseLost(_) => None,
        }
    }
}

// The framework exposes a boxed error at the executor boundary.
pub fn sandbox_error(error: Error) -> ApplicationError {
    match error.downcast::<ApplicationError>() {
        Ok(error) => *error,
        Err(error) => ApplicationError::Execution(error),
    }
}
