use sandbox_worker::error::Error;
use sandbox_worker::executions::infrastructure::cleanup::run_cleanup;
use sandbox_worker::executions::infrastructure::db::connect::connect;
use sandbox_worker::executions::infrastructure::db::repository::inbox_repository::InboxRepository;
use sandbox_worker::retry::retry;
use sandbox_worker::settings::database_settings::DatabaseSettings;

pub async fn bootstrap(settings: DatabaseSettings) -> Result<(), Error> {
    let db = connect(
        &settings.worker_database_url,
        settings.database_max_connections,
    )
    .await?;
    retry(async |stop| {
        let inbox = InboxRepository { db: db.clone() };
        run_cleanup(&inbox, stop).await
    })
    .await
}
