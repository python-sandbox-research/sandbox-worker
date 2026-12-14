use crate::support::integration_context::IntegrationContext;
use lapin::options::QueueDeleteOptions;
use std::time::Duration;
use tokio::time::timeout;

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ; run make test"]
async fn queue_deletion_returns_control_to_the_reconnect_loop() {
    let context = IntegrationContext::new().await;
    let consumer = context.consumer().await;
    context
        .channel
        .queue_delete(context.queue.clone().into(), QueueDeleteOptions::default())
        .await
        .unwrap();

    timeout(Duration::from_secs(10), consumer.run(&context.inbox))
        .await
        .expect("consumer kept waiting after cancellation")
        .expect_err("consumer must report the disconnection");
    context.finish().await;
}
