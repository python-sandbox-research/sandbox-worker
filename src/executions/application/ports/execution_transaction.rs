use crate::executions::application::application_error::ApplicationError;
use sandbox_framework::execution::execution_job::ExecutionJob;
use sandbox_framework::execution::execution_result::ExecutionResult;
use sandbox_framework::session::session_context::SessionContext;
use uuid::Uuid;

pub trait ExecutionTransaction: Send {
    fn load(
        &mut self,
        session_id: &str,
    ) -> impl Future<Output = Result<Option<SessionContext>, ApplicationError>> + Send;
    fn save(
        &mut self,
        session_id: &str,
        session: &SessionContext,
    ) -> impl Future<Output = Result<(), ApplicationError>> + Send;

    type Lease: Copy + Send + Sync;

    fn next_ready(
        &mut self,
    ) -> impl Future<Output = Result<Option<(ExecutionJob, i32, Self::Lease)>, ApplicationError>> + Send;

    fn defer(
        &mut self,
        id: Uuid,
        lease: Self::Lease,
        failures: i32,
        delay_seconds: i32,
    ) -> impl Future<Output = Result<(), ApplicationError>> + Send;

    fn complete(
        &mut self,
        id: Uuid,
        lease: Self::Lease,
    ) -> impl Future<Output = Result<(), ApplicationError>> + Send;

    fn append_result(
        &mut self,
        job: &ExecutionJob,
        result: &ExecutionResult,
    ) -> impl Future<Output = Result<(), ApplicationError>> + Send;

    fn commit(self) -> impl Future<Output = Result<(), ApplicationError>> + Send;
}
