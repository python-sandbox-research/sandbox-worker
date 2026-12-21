use super::publish_confirmed::publish_confirmed;
use crate::error::Error;
use crate::executions::application::application_error::ApplicationError;
use crate::executions::infrastructure::db::repository::vm_result_repository::VmResultRepository;
use crate::executions::infrastructure::messaging::dto::vm_result::VmResult;
use lapin::{BasicProperties, Connection};
use sandbox_framework::execution::{
    execution_job::ExecutionJob, execution_plan::ExecutionPlan, execution_result::ExecutionResult,
    executor::Executor,
};
use sandbox_framework::session::session_controller::SessionController;
use sea_orm::DatabaseConnection;
use std::time::Duration;
use tokio::time::timeout;

pub struct VmExecutor {
    pub connection: Connection,
    queue: String,
    results: VmResultRepository,
}

pub async fn connect_executor(
    url: &str,
    queue: &str,
    db: DatabaseConnection,
) -> Result<VmExecutor, Error> {
    let connection = timeout(
        Duration::from_secs(10),
        Connection::connect(url, Default::default()),
    )
    .await??;
    Ok(VmExecutor {
        connection,
        queue: queue.to_owned(),
        results: VmResultRepository { db },
    })
}

impl Executor for VmExecutor {
    async fn execute(
        &self,
        job: &ExecutionJob,
        plan: &ExecutionPlan,
        _: &impl SessionController,
    ) -> Result<ExecutionResult, Error> {
        if plan != &ExecutionPlan::default() {
            return Err("VM transport does not support session data or file access".into());
        }
        if let Some(payload) = self
            .results
            .register(job.id)
            .await
            .map_err(ApplicationError::from)?
        {
            return serde_json::from_slice::<VmResult>(&payload)?.into_result(job.id, job.id);
        }
        timeout(Duration::from_secs(10), self.request(job))
            .await
            .map_err(|error| ApplicationError::Transport(error.into()))?
            .map_err(ApplicationError::Transport)?;
        Err(ApplicationError::AwaitingVm.into())
    }
}

impl VmExecutor {
    async fn request(&self, job: &ExecutionJob) -> Result<(), Error> {
        let channel = self.connection.create_channel().await?;
        channel.confirm_select(Default::default()).await?;
        let payload = serde_json::to_vec(&serde_json::json!({
            "execution_id": job.id,
            "attempt_id": job.id,
            "language": job.code.language,
            "version": job.code.version,
            "code": job.code.text,
        }))?;
        publish_confirmed(
            &channel,
            &self.queue,
            &payload,
            BasicProperties::default()
                .with_type("execution.requested.v1".into())
                .with_message_id(job.id.to_string().into())
                .with_content_type("application/json".into())
                .with_delivery_mode(2),
            "VM request was not confirmed",
        )
        .await
    }
}
