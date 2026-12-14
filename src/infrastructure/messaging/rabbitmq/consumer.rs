use crate::error::Error;
use crate::infrastructure::db::errors::inbox_error::InboxError;
use crate::infrastructure::db::repository::inbox::Inbox;
use crate::infrastructure::messaging::dto::run_execution::RunExecution;
use futures_util::StreamExt;
use lapin::message::Delivery;
use lapin::options::{
    BasicAckOptions, BasicConsumeOptions, BasicPublishOptions, BasicQosOptions,
    ConfirmSelectOptions, QueueDeclareOptions,
};
use lapin::types::{AMQPValue, FieldTable};
use lapin::{BasicProperties, Channel, Confirmation, Connection, ConnectionProperties, Consumer};
use std::time::Duration;
use tokio::time::{sleep, timeout};

pub struct RabbitConsumer {
    connection: Connection,
    channel: Channel,
    consumer: Consumer,
    invalid_queue: String,
}

impl RabbitConsumer {
    pub async fn connect(url: &str, queue: &str) -> Result<Self, Error> {
        timeout(Duration::from_secs(10), async {
            let connection = Connection::connect(url, ConnectionProperties::default()).await?;
            let channel = connection.create_channel().await?;
            let invalid_queue = format!("{queue}.invalid");
            let mut arguments = FieldTable::default();
            arguments.insert(
                "x-queue-type".into(),
                AMQPValue::LongString("quorum".into()),
            );
            channel
                .queue_declare(
                    invalid_queue.clone().into(),
                    QueueDeclareOptions {
                        durable: true,
                        ..Default::default()
                    },
                    arguments,
                )
                .await?;
            channel
                .confirm_select(ConfirmSelectOptions::default())
                .await?;
            channel.basic_qos(1, BasicQosOptions::default()).await?;
            let consumer = channel
                .basic_consume(
                    queue.into(),
                    "".into(),
                    BasicConsumeOptions::default(),
                    FieldTable::default(),
                )
                .await?;
            Ok::<_, Error>(Self {
                connection,
                channel,
                consumer,
                invalid_queue,
            })
        })
        .await?
    }

    pub async fn receive_one(&mut self, inbox: &Inbox) -> Result<(), Error> {
        let delivery = self
            .consumer
            .next()
            .await
            .ok_or_else(|| std::io::Error::other("consumer was cancelled"))??;
        match RunExecution::decode(&delivery) {
            Ok(job) => loop {
                match inbox.receive(&job).await {
                    Ok(()) => break,
                    Err(InboxError::Conflict) => {
                        self.quarantine(&delivery).await?;
                        break;
                    }
                    Err(InboxError::Database(error)) => {
                        eprintln!(
                            "Worker inbox unavailable; delivery remains unacknowledged: {error}"
                        );
                        sleep(Duration::from_secs(1)).await;
                    }
                }
            },
            Err(error) => {
                eprintln!("Invalid execution message: {error}");
                self.quarantine(&delivery).await?;
            }
        }
        delivery.ack(BasicAckOptions::default()).await?;
        Ok(())
    }

    async fn quarantine(&self, delivery: &Delivery) -> Result<(), Error> {
        let mut properties = BasicProperties::default()
            .with_delivery_mode(2)
            .with_content_type("application/octet-stream".into())
            .with_type("execution.invalid.v1".into());
        if let Some(id) = delivery.properties.message_id() {
            properties = properties.with_message_id(id.clone());
        }
        if let Some(session) = delivery.properties.correlation_id() {
            properties = properties.with_correlation_id(session.clone());
        }
        let confirmation = timeout(Duration::from_secs(10), async {
            self.channel
                .basic_publish(
                    "".into(),
                    self.invalid_queue.clone().into(),
                    BasicPublishOptions {
                        mandatory: true,
                        ..Default::default()
                    },
                    &delivery.data,
                    properties,
                )
                .await?
                .await
        })
        .await??;
        if !matches!(confirmation, Confirmation::Ack(None)) {
            return Err(std::io::Error::other("quarantine publication was not confirmed").into());
        }
        Ok(())
    }

    pub async fn run(url: &str, queue: &str, inbox: &Inbox) {
        loop {
            match Self::connect(url, queue).await {
                Ok(mut consumer) => {
                    println!("Consuming execution commands from {queue}");
                    loop {
                        if let Err(error) = consumer.receive_one(inbox).await {
                            eprintln!("Consumer delivery failed: {error}");
                            break;
                        }
                    }
                    let _ = timeout(
                        Duration::from_secs(5),
                        consumer.connection.close(200, "reconnect".into()),
                    )
                    .await;
                    eprintln!("Consumer disconnected; reconnecting");
                }
                Err(error) => eprintln!("RabbitMQ consumer unavailable; will retry: {error}"),
            }
            sleep(Duration::from_secs(1)).await;
        }
    }
}
