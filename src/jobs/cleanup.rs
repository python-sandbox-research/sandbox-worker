use crate::error::Error;
use crate::infrastructure::db::repository::inbox::Inbox;
use sea_orm::DatabaseConnection;
use std::time::Duration;
use tokio::time::sleep;

pub async fn run_cleanup(db: &DatabaseConnection) -> Result<(), Error> {
    let inbox = Inbox { db: db.clone() };
    loop {
        if inbox.archive().await? == 0 {
            sleep(Duration::from_secs(3600)).await;
        }
    }
}
