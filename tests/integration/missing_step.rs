use crate::support::{integration_context::IntegrationContext, job::job};
use futures_util::TryStreamExt;
use lapin::options::QueueDeclareOptions;
use sandbox_worker::infrastructure::db::repository::claim_gap::claim_gap;
use sandbox_worker::jobs::run_outbox;
use sea_orm::ConnectionTrait;
use std::time::Duration;
use tokio::time::timeout;

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ"]
async fn missing_step_requests_replay_until_predecessor_arrives() {
    let context = IntegrationContext::new().await;
    let db = &context.inbox.db;
    let second = job(2, "a", 2);
    context.inbox.receive(&second).await.unwrap();
    assert!(claim_gap(db).await.unwrap().is_none());
    let due = "UPDATE execution_inbox SET replay_at = now()";
    db.execute_unprepared(due).await.unwrap();
    let queue = format!("{}.results", context.queue);
    context
        .channel
        .queue_declare(
            queue.clone().into(),
            QueueDeclareOptions {
                exclusive: true,
                ..Default::default()
            },
            Default::default(),
        )
        .await
        .unwrap();
    let mut requests = context
        .channel
        .basic_consume(
            queue.into(),
            "".into(),
            Default::default(),
            Default::default(),
        )
        .await
        .unwrap();
    let settings = context.settings();
    let request = tokio::select! {
        result = run_outbox(&settings, db) => panic!("Outbox stopped: {result:?}"),
        result = timeout(Duration::from_secs(5), requests.try_next()) => result.unwrap().unwrap().unwrap(),
    };
    assert_eq!(
        request.properties.kind().as_ref().unwrap().as_str(),
        "execution.replay.v1"
    );
    assert_eq!(
        request.properties.message_id().as_ref().unwrap().as_str(),
        second.id.to_string()
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&request.data).unwrap(),
        serde_json::json!({"blocked_execution_id": second.id})
    );
    request.ack(Default::default()).await.unwrap();
    assert!(claim_gap(db).await.unwrap().is_none());
    assert!(context.execute_next().await.unwrap().is_none());
    db.execute_unprepared(due).await.unwrap();
    assert_eq!(claim_gap(db).await.unwrap().unwrap().id, second.id);
    let first = job(1, "a", 1);
    context.inbox.receive(&first).await.unwrap();
    db.execute_unprepared(due).await.unwrap();
    assert!(claim_gap(db).await.unwrap().is_none());
    assert_eq!(context.execute_next().await.unwrap(), Some(first.id));
    assert_eq!(context.execute_next().await.unwrap(), Some(second.id));
    drop(requests);
    context.finish().await;
}
