use crate::error::Error;
use crate::infrastructure::messaging::rabbitmq::consumer::RabbitConsumer;
use lapin::options::{
    BasicConsumeOptions, BasicQosOptions, ConfirmSelectOptions, QueueDeclareOptions,
};
use lapin::types::{AMQPValue, FieldTable};
use lapin::{Connection, ConnectionProperties};
use std::time::Duration;
use tokio::time::timeout;

pub async fn connect_consumer(url: &str, queue: &str) -> Result<RabbitConsumer, Error> {
    timeout(Duration::from_secs(10), async {
        let connection = Connection::connect(url, ConnectionProperties::default()).await?;
        let channel = connection.create_channel().await?;
        let invalid_queue = format!("{queue}.invalid");
        let mut arguments = FieldTable::default();
        arguments.insert(
            "x-queue-type".into(),
            AMQPValue::LongString("quorum".into()),
        );
        channel
            .queue_declare(
                invalid_queue.clone().into(),
                QueueDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
                arguments,
            )
            .await?;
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
