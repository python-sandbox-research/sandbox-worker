use crate::error::Error;
use crate::executions::infrastructure::messaging::rabbitmq::declare_queue::declare_queue;
use crate::executions::infrastructure::messaging::rabbitmq::result_publisher::ResultPublisher;
use lapin::options::ConfirmSelectOptions;
use lapin::{Connection, ConnectionProperties};
use std::time::Duration;
use tokio::time::timeout;

pub async fn connect_publisher(url: &str, queue: &str) -> Result<ResultPublisher, Error> {
    timeout(Duration::from_secs(10), async {
        let connection = Connection::connect(url, ConnectionProperties::default()).await?;
        let channel = connection.create_channel().await?;
        let results = format!("{queue}.results");
        declare_queue(&channel, &results).await?;
        channel
            .confirm_select(ConfirmSelectOptions::default())
            .await?;
        Ok(ResultPublisher {
            _connection: connection,
            channel,
            queue: results,
        })
    })
    .await?
}
