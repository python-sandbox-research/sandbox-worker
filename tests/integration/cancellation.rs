use crate::support::integration_context::integration_context;
use lapin::options::QueueDeleteOptions;
use std::time::Duration;
use tokio::time::timeout;

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ; run make test"]
async fn queue_deletion_reports_consumer_cancellation() {
    let context = integration_context().await;
    let mut consumer = context.consumer().await;
    context
        .channel
        .queue_delete(context.queue.clone().into(), QueueDeleteOptions::default())
        .await
        .unwrap();

    timeout(Duration::from_secs(10), consumer.next())
        .await
        .expect("consumer kept waiting after cancellation")
        .expect_err("consumer must report the disconnection");
    context.finish().await;
}
