use crate::executions::application::application_error::ApplicationError;
use crate::executions::application::ports::execution_store::ExecutionStore;
use crate::executions::infrastructure::db::transaction::postgres_execution_transaction::PostgresExecutionTransaction;
use sea_orm::{DatabaseConnection, TransactionTrait};

#[derive(Clone)]
pub struct PostgresExecutionRepository {
    pub db: DatabaseConnection,
}

impl ExecutionStore for PostgresExecutionRepository {
    type Transaction = PostgresExecutionTransaction;
    async fn begin(&self) -> Result<Self::Transaction, ApplicationError> {
        Ok(PostgresExecutionTransaction {
            transaction: self.db.begin().await?,
        })
    }
}
