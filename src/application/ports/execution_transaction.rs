use crate::error::Error;
use sandbox_framework::execution::execution_job::ExecutionJob;
use sandbox_framework::execution::execution_result::ExecutionResult;
use sandbox_framework::session::session_state::SessionState;
use uuid::Uuid;

pub trait ExecutionTransaction: Send {
    fn next_ready(&mut self) -> impl Future<Output = Result<Option<ExecutionJob>, Error>> + Send;

    fn load_state(
        &mut self,
        session_id: &str,
    ) -> impl Future<Output = Result<SessionState, Error>> + Send;

    fn save_state(
        &mut self,
        session_id: &str,
        state: &SessionState,
    ) -> impl Future<Output = Result<(), Error>> + Send;

    fn complete(&mut self, id: Uuid) -> impl Future<Output = Result<(), Error>> + Send;

    fn append_result(
        &mut self,
        job: &ExecutionJob,
        result: &ExecutionResult,
    ) -> impl Future<Output = Result<(), Error>> + Send;

    fn commit(self) -> impl Future<Output = Result<(), Error>> + Send;

    fn rollback(self) -> impl Future<Output = Result<(), Error>> + Send;
}
