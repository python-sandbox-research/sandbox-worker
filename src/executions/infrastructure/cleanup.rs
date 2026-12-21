use crate::error::Error;
use crate::executions::infrastructure::db::repository::inbox_repository::InboxRepository;
use crate::shutdown::Shutdown;
use std::time::Duration;

pub async fn run_cleanup(inbox: &InboxRepository, stop: &mut Shutdown) -> Result<(), Error> {
    let mut delay = Duration::ZERO;
    while !stop.during(delay).await {
        delay = if inbox.archive().await? == 0 {
            Duration::from_secs(3600)
        } else {
            Duration::ZERO
        };
    }
    Ok(())
}
