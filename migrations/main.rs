#[path = "mod.rs"]
mod migrations;

use crate::migrations::migrator::Migrator;
use sandbox_worker::error::Error;
use sandbox_worker::infrastructure::db::connect::connect;
use sandbox_worker::settings::database_settings::DatabaseSettings;

#[tokio::main]
async fn main() -> Result<(), Error> {
    let settings = DatabaseSettings::load()?;
    let db = connect(&settings.worker_database_url).await?;
    Migrator::apply(&db).await?;
    db.close().await?;
    println!("Worker database migrations completed");
    Ok(())
}
