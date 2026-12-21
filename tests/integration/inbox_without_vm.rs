use crate::support::{integration_context::IntegrationContext, job::job};
use sandbox_worker::jobs::run_inbox;
use std::time::Duration;
use tokio::time::timeout;

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ"]
async fn inbox_accepts_commands_without_vm_connection() {
    let context = IntegrationContext::new().await;
    let mut settings = context.settings();
    settings.vm_amqp_url = "invalid".into();
    let command = job(1, "a", 1);
    context.publish(&command).await;
    let check = async {
        while context.execute_next().await.unwrap().is_none() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(*context.executor.jobs.lock().unwrap(), [command]);
    };
    tokio::select! {
        result = run_inbox(&settings, &context.inbox.db) => panic!("Inbox stopped: {result:?}"),
        result = timeout(Duration::from_secs(10), check) => result.unwrap(),
    }
    context.finish().await;
}
