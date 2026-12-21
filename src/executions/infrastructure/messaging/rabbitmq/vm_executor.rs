use super::publish_confirmed::publish_confirmed;
use crate::error::Error;
use crate::executions::application::application_error::ApplicationError;
use crate::executions::infrastructure::messaging::rabbitmq::decode_vm_reply::decode_vm_reply;
use futures_util::TryStreamExt;
use lapin::message::Delivery;
use lapin::options::BasicConsumeOptions;
use lapin::{BasicProperties, Connection};
use sandbox_framework::execution::{
    execution_job::ExecutionJob, execution_plan::ExecutionPlan, execution_result::ExecutionResult,
    executor::Executor,
};
use sandbox_framework::session::session_controller::SessionController;
use std::time::Duration;
use tokio::time::timeout;

const REPLY_TO: &str = "amq.rabbitmq.reply-to";

pub struct VmExecutor {
    pub connection: Connection,
    pub queue: String,
}

pub async fn connect_executor(url: &str, queue: &str) -> Result<VmExecutor, Error> {
    let connection = timeout(
        Duration::from_secs(10),
        Connection::connect(url, Default::default()),
    )
    .await??;
    Ok(VmExecutor {
        connection,
        queue: queue.to_owned(),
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
        let reply = timeout(Duration::from_secs(40), self.request(job))
            .await
            .map_err(|error| ApplicationError::Transport(error.into()))?
            .map_err(ApplicationError::Transport)?;
        decode_vm_reply(reply, job.id)
    }
}

impl VmExecutor {
    async fn request(&self, job: &ExecutionJob) -> Result<Delivery, Error> {
        let channel = self.connection.create_channel().await?;
        channel.confirm_select(Default::default()).await?;
        let mut replies = channel
            .basic_consume(
                REPLY_TO.into(),
                "".into(),
                BasicConsumeOptions {
                    no_ack: true,
                    ..Default::default()
                },
                Default::default(),
            )
            .await?;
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
                .with_delivery_mode(2)
                .with_reply_to(REPLY_TO.into()),
            "VM request was not confirmed",
        )
        .await?;
        replies
            .try_next()
            .await?
            .ok_or_else(|| "VM reply consumer cancelled".into())
    }
}
