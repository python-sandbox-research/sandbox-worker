use crate::error::Error;
use crate::infrastructure::db::model::result_outbox;
use lapin::options::{BasicPublishOptions, ConfirmSelectOptions};
use lapin::{BasicProperties, Channel, Confirmation, Connection, ConnectionProperties};
use sea_orm::{DatabaseConnection, EntityTrait, QueryOrder, QuerySelect, TransactionTrait};
use std::time::Duration;
use tokio::time::{sleep, timeout};

pub struct ResultPublisher {
    _connection: Connection,
    channel: Channel,
    queue: String,
}

impl ResultPublisher {
    pub async fn connect(url: &str, queue: &str) -> Result<Self, Error> {
        timeout(Duration::from_secs(10), async {
            let connection = Connection::connect(url, ConnectionProperties::default()).await?;
            let channel = connection.create_channel().await?;
            channel
                .confirm_select(ConfirmSelectOptions::default())
                .await?;
            Ok(Self {
                _connection: connection,
                channel,
                queue: format!("{queue}.results"),
            })
        })
        .await?
    }

    pub async fn run(&self, db: &DatabaseConnection) -> Result<(), Error> {
        loop {
            let tx = db.begin().await?;
            let message = result_outbox::Entity::find()
                .order_by_asc(result_outbox::Column::Sequence)
                .lock_exclusive()
                .one(&tx)
                .await?;
            let Some(message) = message else {
                tx.rollback().await?;
                sleep(Duration::from_millis(200)).await;
                continue;
            };
            self.publish(&message).await?;
            result_outbox::Entity::delete_by_id(message.sequence)
                .exec(&tx)
                .await?;
            tx.commit().await?;
        }
    }

    async fn publish(&self, message: &result_outbox::Model) -> Result<(), Error> {
        let payload = serde_json::to_vec(&message.payload)?;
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
                        .with_type("execution.result.v1".into())
                        .with_message_id(message.execution_id.to_string().into()),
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
