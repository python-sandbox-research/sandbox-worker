use crate::application::ports::execution_transaction::ExecutionTransaction;
use crate::error::Error;

pub trait ExecutionStore: Send + Sync {
    type Transaction: ExecutionTransaction;

    fn begin(&self) -> impl Future<Output = Result<Self::Transaction, Error>> + Send;
}
