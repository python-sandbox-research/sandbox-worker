mod bootstrap;

use crate::bootstrap::bootstrap;
use sandbox_worker::error::Error;
use sandbox_worker::settings::database_settings::DatabaseSettings;

#[tokio::main]
async fn main() -> Result<(), Error> {
    let settings: DatabaseSettings = envy::from_env()?;
    bootstrap(settings).await
}
