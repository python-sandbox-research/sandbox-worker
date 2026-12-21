use crate::support::integration_context::payload;
use crate::support::integration_context::properties;
use crate::support::{integration_context::integration_context, job::job};

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ; run make test"]
async fn redelivered_v1_job_matches_migrated_uuid_without_running_twice() {
    let context = integration_context().await;
    let mut consumer = context.consumer().await;
    let mut migrated = job(1, "session", 1);
    migrated.id = uuid::uuid!("00000000-0000-8007-8fff-ffffffffffff");
    let mut legacy = payload(&migrated);
    legacy["execution_id"] = i64::MAX.into();
    legacy["message_id"] = i64::MAX.to_string().into();
    legacy["schema_version"] = 1.into();
    let properties = properties(&migrated)
        .with_message_id(i64::MAX.to_string().into())
        .with_type("execution.run.v1".into());
    context
        .publish_raw(&serde_json::to_vec(&legacy).unwrap(), properties)
        .await;
    context.receive(&mut consumer).await.unwrap();
    assert_eq!(context.execute_next().await.unwrap(), Some(migrated.id));
    context.publish(&migrated).await;
    context.receive(&mut consumer).await.unwrap();
    assert_eq!(context.execute_next().await.unwrap(), None);
    assert_eq!(*context.executor.jobs.lock().unwrap(), [migrated]);
    drop(consumer);
    context.finish().await;
}
