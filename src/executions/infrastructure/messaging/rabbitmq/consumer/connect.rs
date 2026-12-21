use crate::error::Error;
use crate::executions::infrastructure::messaging::rabbitmq::consumer::RabbitConsumer;
use crate::executions::infrastructure::messaging::rabbitmq::declare_queue::declare_queue;
use lapin::options::{BasicConsumeOptions, BasicQosOptions, ConfirmSelectOptions};
use lapin::types::FieldTable;
use lapin::{Connection, ConnectionProperties};
use std::time::Duration;
use tokio::time::timeout;

pub async fn connect_consumer(url: &str, queue: &str) -> Result<RabbitConsumer, Error> {
    timeout(Duration::from_secs(10), async {
        let connection = Connection::connect(url, ConnectionProperties::default()).await?;
        let channel = connection.create_channel().await?;
        let invalid_queue = format!("{queue}.invalid");
        declare_queue(&channel, queue).await?;
        declare_queue(&channel, &invalid_queue).await?;
        channel
            .confirm_select(ConfirmSelectOptions::default())
            .await?;
        channel.basic_qos(1, BasicQosOptions::default()).await?;
        let consumer = channel
            .basic_consume(
                queue.into(),
                "".into(),
                BasicConsumeOptions::default(),
                FieldTable::default(),
            )
            .await?;
        Ok::<_, Error>(RabbitConsumer {
            _connection: connection,
            channel,
            consumer,
            invalid_queue,
        })
    })
    .await?
}
