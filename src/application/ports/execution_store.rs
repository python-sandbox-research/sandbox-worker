use crate::application::ports::execution_transaction::ExecutionTransaction;
use crate::error::Error;

pub trait ExecutionStore: Send + Sync {
    type Transaction: ExecutionTransaction;

    fn is_storage_error(&self, error: &Error) -> bool;

    fn begin(&self) -> impl Future<Output = Result<Self::Transaction, Error>> + Send;
}
