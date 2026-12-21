use crate::error::Error;
use crate::executions::infrastructure::db::errors::inbox_error::InboxError;
use crate::executions::infrastructure::db::repository::inbox_repository::InboxRepository;
use crate::executions::infrastructure::messaging::dto::run_execution::decode_run_execution;
use crate::executions::infrastructure::messaging::rabbitmq::consumer::RabbitConsumer;
use lapin::message::Delivery;

pub async fn receive(
    inbox: &InboxRepository,
    consumer: &RabbitConsumer,
    delivery: Delivery,
) -> Result<(), Error> {
    match decode_run_execution(&delivery) {
        Ok(job) => match inbox.receive(&job).await {
            Ok(()) => {}
            Err(InboxError::Conflict) => consumer.quarantine(&delivery).await?,
            Err(InboxError::Database(error)) => return Err(error.into()),
        },
        Err(error) => {
            eprintln!("Invalid execution message: {error}");
            consumer.quarantine(&delivery).await?;
        }
    }
    delivery.ack(Default::default()).await?;
    Ok(())
}
