mod connect;
pub use connect::connect_consumer;

use crate::error::Error;
use futures_util::TryStreamExt;
use lapin::message::Delivery;
use lapin::options::BasicPublishOptions;
use lapin::{BasicProperties, Channel, Confirmation, Connection, Consumer};
use std::time::Duration;
use tokio::time::timeout;

pub struct RabbitConsumer {
    _connection: Connection,
    channel: Channel,
    consumer: Consumer,
    invalid_queue: String,
}

impl RabbitConsumer {
    pub async fn next(&mut self) -> Result<Delivery, Error> {
        self.consumer
            .try_next()
            .await?
            .ok_or_else(|| "Consumer was cancelled".into())
    }

    pub async fn quarantine(&self, delivery: &Delivery) -> Result<(), Error> {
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
}
