use crate::support::{integration_context::integration_context, job::job};
use std::time::Duration;
use tokio::time::timeout;

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ"]
async fn inbox_accepts_commands_without_vm_connection() {
    let context = integration_context().await;
    let mut stop = sandbox_worker::shutdown::shutdown().unwrap();
    context
        .channel
        .queue_delete(context.queue.clone().into(), Default::default())
        .await
        .unwrap();
    let consumer = context.consumer().await;
    let command = job(1, "a", 1);
    context.publish(&command).await;
    let check = async {
        while context.execute_next().await.unwrap().is_none() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(*context.executor.jobs.lock().unwrap(), [command]);
    };
    tokio::select! {
        result = consumer.run(&context.inbox, &mut stop) => panic!("Inbox stopped: {result:?}"),
        result = timeout(Duration::from_secs(10), check) => result.unwrap(),
    }
    context.finish().await;
}
