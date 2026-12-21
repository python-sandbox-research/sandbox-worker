use crate::error::Error;
use crate::shutdown::{Shutdown, shutdown};
use std::time::Duration;

pub async fn retry(
    mut run: impl AsyncFnMut(&mut Shutdown) -> Result<(), Error>,
) -> Result<(), Error> {
    let mut stop = shutdown()?;
    while let Err(error) = run(&mut stop).await {
        eprintln!("Background process failed, retrying in 1s: {error}");
        if stop.during(Duration::from_secs(1)).await {
            break;
        }
    }
    Ok(())
}
