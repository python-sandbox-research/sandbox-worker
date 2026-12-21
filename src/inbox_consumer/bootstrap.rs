use sandbox_worker::error::Error;
use sandbox_worker::executions::infrastructure::db::connect::connect;
use sandbox_worker::executions::infrastructure::db::repository::inbox_repository::InboxRepository;
use sandbox_worker::executions::infrastructure::messaging::rabbitmq::consumer::connect_consumer;
use sandbox_worker::retry::retry;
use sandbox_worker::settings::messaging_settings::MessagingSettings;

pub async fn bootstrap(settings: MessagingSettings) -> Result<(), Error> {
    let db = connect(
        &settings.worker_database_url,
        settings.database_max_connections,
    )
    .await?;
    retry(async |stop| {
        let inbox = InboxRepository { db: db.clone() };
        connect_consumer(&settings.amqp_url, &settings.execution_queue)
            .await?
            .run(&inbox, stop)
            .await
    })
    .await
}
