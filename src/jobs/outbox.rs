use crate::error::Error;
use crate::infrastructure::db::model::result_outbox;
use crate::infrastructure::messaging::rabbitmq::result_publisher::connect_publisher;
use crate::settings::worker_settings::WorkerSettings;
use sea_orm::{DatabaseConnection, EntityTrait, QueryOrder, QuerySelect, TransactionTrait};
use std::time::Duration;
use tokio::time::sleep;

pub async fn run_outbox(settings: &WorkerSettings, db: &DatabaseConnection) -> Result<(), Error> {
    let publisher = connect_publisher(&settings.amqp_url, &settings.execution_queue).await?;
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
        publisher
            .publish(message.execution_id, &message.payload)
            .await?;
        result_outbox::Entity::delete_by_id(message.sequence)
            .exec(&tx)
            .await?;
        tx.commit().await?;
    }
}
