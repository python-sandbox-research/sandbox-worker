mod retry;

use crate::retry::retry;
use sandbox_worker::error::Error;
use sandbox_worker::infrastructure::db::connect::connect;
use sandbox_worker::jobs::{run_cleanup, run_executor, run_inbox, run_outbox};
use sandbox_worker::settings::worker_settings::WorkerSettings;
use sandbox_worker::shutdown::shutdown;

#[tokio::main]
async fn main() -> Result<(), Error> {
    let settings: WorkerSettings = envy::from_env()?;
    let db = connect(&settings.worker_database_url).await?;
    tokio::select! {
        _ = retry("Inbox", || run_inbox(&settings, &db)) => {},
        _ = retry("Executor", || run_executor(&settings, &db)) => {},
        _ = retry("Outbox", || run_outbox(&settings, &db)) => {},
        _ = retry("Cleanup", || run_cleanup(&db)) => {},
        _ = shutdown() => {},
    }
    Ok(())
}
