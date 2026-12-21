mod bootstrap;

use crate::bootstrap::bootstrap;
use sandbox_worker::error::Error;
use sandbox_worker::settings::messaging_settings::MessagingSettings;

#[tokio::main]
async fn main() -> Result<(), Error> {
    let settings: MessagingSettings = envy::from_env()?;
    bootstrap(settings).await
}
