#[path = "mod.rs"]
mod migrations;

use crate::migrations::migrator::apply_migrations;
use sandbox_worker::error::Error;
use sandbox_worker::executions::infrastructure::db::connect::connect;
use sandbox_worker::settings::database_settings::DatabaseSettings;

#[tokio::main]
async fn main() -> Result<(), Error> {
    let settings: DatabaseSettings = envy::from_env()?;
    let db = connect(
        &settings.worker_database_url,
        settings.database_max_connections,
    )
    .await?;
    apply_migrations(&db).await?;
    db.close().await?;
    println!("Worker database migrations completed");
    Ok(())
}
