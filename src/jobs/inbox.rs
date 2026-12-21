use crate::error::Error;
use crate::infrastructure::db::repository::inbox::Inbox;
use crate::infrastructure::messaging::rabbitmq::consumer::connect_consumer;
use crate::jobs::receive::receive;
use crate::settings::worker_settings::WorkerSettings;
use sea_orm::DatabaseConnection;

pub async fn run_inbox(settings: &WorkerSettings, db: &DatabaseConnection) -> Result<(), Error> {
    let inbox = Inbox { db: db.clone() };
    let mut consumer = connect_consumer(&settings.amqp_url, &settings.execution_queue).await?;
    loop {
        let delivery = consumer.next().await?;
        receive(&inbox, &consumer, delivery).await?;
    }
}
