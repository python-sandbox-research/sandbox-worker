use crate::error::Error;
use crate::infrastructure::db::model::result_outbox;
use lapin::options::BasicPublishOptions;
use lapin::{BasicProperties, Channel, Confirmation};
use sea_orm::{DatabaseConnection, EntityTrait, QueryOrder, QuerySelect, TransactionTrait};
use std::time::Duration;
use tokio::time::{sleep, timeout};

pub struct ResultPublisher {
    pub channel: Channel,
    pub queue: String,
}

impl ResultPublisher {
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
            result_outbox::Entity::delete_by_id(message.sequence)
                .exec(&tx)
                .await?;
            tx.commit().await?;
        }
    }
}
