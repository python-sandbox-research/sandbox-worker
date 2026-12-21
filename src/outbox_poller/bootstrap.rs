use sandbox_worker::error::Error;
use sandbox_worker::executions::infrastructure::db::connect::connect;
use sandbox_worker::executions::infrastructure::messaging::rabbitmq::result_publisher::connect_publisher;
use sandbox_worker::executions::infrastructure::outbox::poller::OutboxPoller;
use sandbox_worker::retry::retry;
use sandbox_worker::settings::messaging_settings::MessagingSettings;

pub async fn bootstrap(settings: MessagingSettings) -> Result<(), Error> {
    let db = connect(
        &settings.worker_database_url,
        settings.database_max_connections,
    )
    .await?;
    retry(async |stop| {
        let publisher = connect_publisher(&settings.amqp_url, &settings.execution_queue).await?;
        OutboxPoller {
            db: db.clone(),
            publisher,
        }
        .run(stop)
        .await
    })
    .await
}
