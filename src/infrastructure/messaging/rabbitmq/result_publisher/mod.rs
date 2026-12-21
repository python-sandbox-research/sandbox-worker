mod connect;
pub use connect::connect_publisher;

use crate::error::Error;
use lapin::options::BasicPublishOptions;
use lapin::{BasicProperties, Channel, Confirmation, Connection};
use std::time::Duration;
use tokio::time::timeout;
use uuid::Uuid;

pub struct ResultPublisher {
    _connection: Connection,
    channel: Channel,
    queue: String,
}

impl ResultPublisher {
    pub async fn publish(
        &self,
        kind: &str,
        id: Uuid,
        payload: &serde_json::Value,
    ) -> Result<(), Error> {
        let payload = serde_json::to_vec(payload)?;
        let confirmation = timeout(Duration::from_secs(10), async {
            self.channel
                .basic_publish(
                    "".into(),
                    self.queue.clone().into(),
                    BasicPublishOptions {
                        mandatory: true,
                        ..Default::default()
                    },
                    &payload,
                    BasicProperties::default()
                        .with_delivery_mode(2)
                        .with_content_type("application/json".into())
                        .with_type(kind.into())
                        .with_message_id(id.to_string().into()),
                )
                .await?
                .await
        })
        .await??;
        if !matches!(confirmation, Confirmation::Ack(None)) {
            return Err("Result publication was not confirmed".into());
        }
        Ok(())
    }
}
