use crate::error::Error;
use crate::infrastructure::messaging::rabbitmq::decode_vm_reply::decode_vm_reply;
use futures_util::TryStreamExt;
use lapin::options::{BasicConsumeOptions, BasicPublishOptions};
use lapin::{BasicProperties, Channel, Confirmation, Connection};
use sandbox_framework::execution::{
    execution_job::ExecutionJob, execution_plan::ExecutionPlan, execution_result::ExecutionResult,
    executor::Executor,
};
use sandbox_framework::session::session_controller::SessionController;
use std::time::Duration;
use tokio::time::timeout;
use uuid::Uuid;

const REPLY_TO: &str = "amq.rabbitmq.reply-to";

pub struct VmExecutor {
    pub connection: Connection,
    pub queue: String,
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
        timeout(Duration::from_secs(40), self.request(job)).await?
    }
}

impl VmExecutor {
    async fn request(&self, job: &ExecutionJob) -> Result<ExecutionResult, Error> {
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
        let attempt = job.id;
        self.publish(&channel, job, attempt).await?;
        let reply = replies
            .try_next()
            .await?
            .ok_or("VM reply consumer cancelled")?;
        decode_vm_reply(reply, job.id, attempt)
    }

    async fn publish(
        &self,
        channel: &Channel,
        job: &ExecutionJob,
        attempt: Uuid,
    ) -> Result<(), Error> {
        let payload = serde_json::to_vec(&serde_json::json!({
            "execution_id": job.id,
            "attempt_id": attempt,
            "language": job.code.language,
            "version": job.code.version,
            "code": job.code.text,
        }))?;
        let confirmation = channel
            .basic_publish(
                "".into(),
                self.queue.clone().into(),
                BasicPublishOptions {
                    mandatory: true,
                    ..Default::default()
                },
                &payload,
                BasicProperties::default()
                    .with_type("execution.requested.v1".into())
                    .with_message_id(attempt.to_string().into())
                    .with_content_type("application/json".into())
                    .with_delivery_mode(2)
                    .with_reply_to(REPLY_TO.into()),
            )
            .await?
            .await?;
        if !matches!(confirmation, Confirmation::Ack(None)) {
            return Err("VM request was not confirmed".into());
        }
        Ok(())
    }
}
