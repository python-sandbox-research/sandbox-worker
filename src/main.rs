mod run_consumer;
mod run_dispatcher;

use crate::run_consumer::run_consumer;
use crate::run_dispatcher::run_dispatcher;
use sandbox_worker::error::Error;
use sandbox_worker::infrastructure::db::connect::connect;
use sandbox_worker::infrastructure::db::repository::inbox::Inbox;
use sandbox_worker::settings::worker_settings::WorkerSettings;
use sandbox_worker::shutdown::shutdown;

#[tokio::main]
async fn main() -> Result<(), Error> {
    let settings = WorkerSettings::load()?;
    let inbox = Inbox {
        db: connect(&settings.worker_database_url).await?,
    };
    tokio::select! {
        _ = run_consumer(&settings, &inbox) => {},
        _ = run_dispatcher(inbox.clone(), settings.firecracker_socket.clone()) => {},
        _ = shutdown() => {},
    }
    Ok(())
}
