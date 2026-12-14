use crate::support::{integration_context::IntegrationContext, job::job};
use lapin::options::{BasicAckOptions, BasicGetOptions};
use sandbox_worker::infrastructure::db::model::job as stored_job;
use sea_orm::{EntityTrait, PaginatorTrait};

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ; run make test"]
async fn malformed_and_conflicting_commands_are_quarantined_without_overwriting_jobs() {
    let context = IntegrationContext::new().await;
    let mut consumer = context.consumer().await;
    let original = job(1, "session", 1);
    let mut future = IntegrationContext::payload(&original);
    future["schema_version"] = 2.into();
    let mut empty = IntegrationContext::payload(&original);
    empty["code"] = "  ".into();
    for bytes in [
        b"{".to_vec(),
        serde_json::to_vec(&future).unwrap(),
        serde_json::to_vec(&empty).unwrap(),
    ] {
        context
            .publish_raw(
                &bytes,
                IntegrationContext::properties(&original).with_expiration("60000".into()),
            )
            .await;
        context.receive(&mut consumer).await.unwrap();
        let quarantined = context
            .channel
            .basic_get(
                format!("{}.invalid", context.queue).into(),
                BasicGetOptions::default(),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(quarantined.data, bytes);
        assert_eq!(quarantined.properties.expiration(), &None);
        assert_eq!(quarantined.properties.delivery_mode(), &Some(2));
        quarantined.ack(BasicAckOptions::default()).await.unwrap();
    }
    assert_eq!(
        stored_job::Entity::find()
            .count(&context.inbox.db)
            .await
            .unwrap(),
        0
    );
    context.publish(&original).await;
    context.receive(&mut consumer).await.unwrap();
    let mut changed = original.clone();
    changed.code = "different code".into();
    context.publish(&changed).await;
    context.receive(&mut consumer).await.unwrap();
    let quarantined = context
        .channel
        .basic_get(
            format!("{}.invalid", context.queue).into(),
            BasicGetOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    quarantined.ack(BasicAckOptions::default()).await.unwrap();
    assert_eq!(context.dispatcher().execute_next().await.unwrap(), Some(1));
    assert_eq!(*context.executor.jobs.lock().unwrap(), [original]);
    drop(consumer);
    context.finish().await;
}
