mod connect;
pub use connect::connect_consumer;

use super::publish_confirmed::publish_confirmed;
use crate::error::Error;
use futures_util::TryStreamExt;
use lapin::message::Delivery;
use lapin::{BasicProperties, Channel, Connection, Consumer};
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
        timeout(
            Duration::from_secs(10),
            publish_confirmed(
                &self.channel,
                &self.invalid_queue,
                &delivery.data,
                properties,
                "quarantine publication was not confirmed",
            ),
        )
        .await?
    }
}
