mod bootstrap;

use crate::bootstrap::bootstrap;
use sandbox_worker::error::Error;
use sandbox_worker::settings::executor_settings::ExecutorSettings;

#[tokio::main]
async fn main() -> Result<(), Error> {
    let settings: ExecutorSettings = envy::from_env()?;
    bootstrap(settings).await
}
