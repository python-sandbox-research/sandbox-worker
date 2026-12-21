use crate::error::Error;
use std::fmt;

#[derive(Debug)]
pub struct TransportError(pub Error);

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for TransportError {}
