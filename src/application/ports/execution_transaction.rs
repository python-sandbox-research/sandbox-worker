use crate::error::Error;
use sandbox_framework::execution::execution_job::ExecutionJob;
use sandbox_framework::execution::execution_result::ExecutionResult;
use sandbox_framework::session::session_repository::SessionRepository;
use uuid::Uuid;

pub trait ExecutionTransaction: SessionRepository {
    type Lease: Copy + Send + Sync;

    fn next_ready(
        &mut self,
    ) -> impl Future<Output = Result<Option<(ExecutionJob, i32, Self::Lease)>, Error>> + Send;

    fn defer(
        &mut self,
        id: Uuid,
        lease: Self::Lease,
        failures: i32,
        delay_seconds: i32,
    ) -> impl Future<Output = Result<(), Error>> + Send;

    fn complete(
        &mut self,
        id: Uuid,
        lease: Self::Lease,
    ) -> impl Future<Output = Result<(), Error>> + Send;

    fn append_result(
        &mut self,
        job: &ExecutionJob,
        result: &ExecutionResult,
    ) -> impl Future<Output = Result<(), Error>> + Send;

    fn commit(self) -> impl Future<Output = Result<(), Error>> + Send;
}
