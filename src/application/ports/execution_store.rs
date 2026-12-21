use crate::application::ports::execution_transaction::ExecutionTransaction;
use crate::error::Error;
use sandbox_framework::session::{
    session_context::SessionContext, session_repository::SessionRepository,
};

pub trait ExecutionStore: Send + Sync {
    type Transaction: ExecutionTransaction;

    fn session_snapshot<'a>(
        &self,
        original: Option<&'a SessionContext>,
        updated: &'a mut Option<SessionContext>,
    ) -> impl SessionRepository + 'a;

    fn is_storage_error(&self, error: &Error) -> bool;

    fn begin(&self) -> impl Future<Output = Result<Self::Transaction, Error>> + Send;
}
