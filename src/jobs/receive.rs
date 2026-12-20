use crate::error::Error;
use crate::infrastructure::db::errors::inbox_error::InboxError;
use crate::infrastructure::db::repository::inbox::Inbox;
use crate::infrastructure::messaging::dto::run_execution::RunExecution;
use crate::infrastructure::messaging::rabbitmq::consumer::RabbitConsumer;
use lapin::message::Delivery;

pub async fn receive(
    inbox: &Inbox,
    consumer: &RabbitConsumer,
    delivery: Delivery,
) -> Result<(), Error> {
    match RunExecution::decode(&delivery) {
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
