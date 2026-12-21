use crate::support::{integration_context::IntegrationContext, job::job};
use futures_util::TryStreamExt;
use sandbox_worker::jobs::run_executor;
use sea_orm::ConnectionTrait;
use serde_json::Value;
use std::time::Duration;
use tokio::time::timeout;

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ"]
async fn saved_job_reaches_vm_queue_before_waiting_for_new_commands() {
    let context = IntegrationContext::new().await;
    let pending = job(1, "session", 1);
    context.inbox.receive(&pending).await.unwrap();
    let mut settings = context.settings();
    settings.vm_request_queue = context.queue.clone();
    settings.execution_queue = format!("{}.missing", context.queue);
    let mut requests = context
        .channel
        .basic_consume(
            settings.vm_request_queue.clone().into(),
            "".into(),
            Default::default(),
            Default::default(),
        )
        .await
        .unwrap();

    let check = async {
        let delivery = requests.try_next().await.unwrap().unwrap();
        context
            .inbox
            .db
            .execute_unprepared("SELECT id FROM execution_inbox FOR UPDATE NOWAIT")
            .await
            .unwrap();
        assert_eq!(context.execute_next().await.unwrap(), None);
        delivery
    };
    let delivery = tokio::select! {
        result = run_executor(&settings, &context.inbox.db) => panic!("Executor stopped: {result:?}"),
        result = timeout(Duration::from_secs(10), check) => result.unwrap(),
    };
    let request: Value = serde_json::from_slice(&delivery.data).unwrap();
    assert_eq!(request["execution_id"], pending.id.to_string());
    assert_eq!(request["code"], pending.code.text);
    delivery.ack(Default::default()).await.unwrap();
    context.finish().await;
}
