use crate::support::integration_context::payload;
use crate::support::integration_context::properties;
use crate::support::{integration_context::integration_context, job::job};
use lapin::options::{BasicAckOptions, BasicGetOptions};
use sandbox_worker::executions::infrastructure::db::model::job as stored_job;
use sea_orm::{EntityTrait, PaginatorTrait};

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ; run make test"]
async fn malformed_and_conflicting_commands_are_quarantined_without_overwriting_jobs() {
    let context = integration_context().await;
    let mut consumer = context.consumer().await;
    let original = job(1, "session", 1);
    let mut future = payload(&original);
    future["schema_version"] = 3.into();
    let mut invalid_id = payload(&original);
    invalid_id["execution_id"] = 1.into();
    let mut wrong_version = original.clone();
    wrong_version.id = uuid::uuid!("39256133-5c27-41fe-a767-3a4dea90b1e6");
    let mut empty = payload(&original);
    empty["code"] = "  ".into();
    let mut nul = original.clone();
    nul.code.text = "x\0y".into();
    let mut oversized = original.clone();
    oversized.code.text = "x".repeat(64 * 1024 + 1);
    let mut runtime = original.clone();
    runtime.code.version = ".15".into();
    for (bytes, job) in [
        (b"{".to_vec(), &original),
        (serde_json::to_vec(&payload(&nul)).unwrap(), &nul),
        (
            serde_json::to_vec(&payload(&oversized)).unwrap(),
            &oversized,
        ),
        (serde_json::to_vec(&payload(&runtime)).unwrap(), &runtime),
        (serde_json::to_vec(&future).unwrap(), &original),
        (serde_json::to_vec(&invalid_id).unwrap(), &original),
        (serde_json::to_vec(&empty).unwrap(), &original),
        (
            serde_json::to_vec(&payload(&wrong_version)).unwrap(),
            &wrong_version,
        ),
    ] {
        context
            .publish_raw(&bytes, properties(job).with_expiration("60000".into()))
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
    changed.code.text = "different code".into();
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
    assert_eq!(context.execute_next().await.unwrap(), Some(original.id));
    assert_eq!(*context.executor.jobs.lock().unwrap(), [original]);
    drop(consumer);
    context.finish().await;
}
