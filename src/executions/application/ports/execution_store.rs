use super::execution_transaction::ExecutionTransaction;
use crate::executions::application::application_error::ApplicationError;

pub trait ExecutionStore: Send + Sync {
    type Transaction: ExecutionTransaction;

    fn begin(&self) -> impl Future<Output = Result<Self::Transaction, ApplicationError>> + Send;
}
