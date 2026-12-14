use crate::support::{integration_context::IntegrationContext, job::job};
use lapin::options::BasicGetOptions;
use sandbox_worker::infrastructure::db::model::job as stored_job;
use sea_orm::{EntityTrait, PaginatorTrait};

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ; run make test"]
async fn inbox_survives_reconnect_and_redelivery_without_repeating_completed_execution() {
    let mut context = IntegrationContext::new().await;
    let first = job(1, "session", 1);
    context.publish(&first).await;
    let channel = context.connection.create_channel().await.unwrap();
    let unacknowledged = channel
        .basic_get(context.queue.clone().into(), BasicGetOptions::default())
        .await
        .unwrap()
        .unwrap();
    context.inbox.receive(&first).await.unwrap();
    context.inbox.db.clone().close().await.unwrap();
    context.inbox = context.reconnect().await;
    channel
        .close(200, "simulate consumer crash before ACK".into())
        .await
        .unwrap();
    drop(unacknowledged);
    let mut consumer = context.consumer().await;
    context.receive(&mut consumer).await.unwrap();
    assert_eq!(
        stored_job::Entity::find()
            .count(&context.inbox.db)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        context.dispatcher().execute_next().await.unwrap(),
        Some(first.id)
    );
    context.publish(&first).await;
    context.receive(&mut consumer).await.unwrap();
    assert_eq!(context.dispatcher().execute_next().await.unwrap(), None);
    assert_eq!(*context.executor.jobs.lock().unwrap(), [first]);
    assert!(
        context
            .channel
            .basic_get(context.queue.clone().into(), BasicGetOptions::default())
            .await
            .unwrap()
            .is_none()
    );
    drop(consumer);
    context.finish().await;
}
