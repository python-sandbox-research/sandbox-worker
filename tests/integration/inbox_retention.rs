use crate::support::{integration_context::IntegrationContext, job::job};
use sandbox_worker::infrastructure::db::{
    errors::inbox_error::InboxError, model::job as stored_job, repository::claim_gap::claim_gap,
};
use sea_orm::{ConnectionTrait, EntityTrait, PaginatorTrait};

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ"]
async fn cleanup_preserves_delivery_deduplication_and_step_order() {
    let context = IntegrationContext::new().await;
    let inbox = &context.inbox;
    let first = job(1, "a", 1);
    let next = job(2, "a", 2);
    inbox.receive(&first).await.unwrap();
    inbox.receive(&next).await.unwrap();
    assert_eq!(context.execute_next().await.unwrap(), Some(first.id));
    let db = &inbox.db;
    db.execute_unprepared(
        "UPDATE execution_inbox SET created_at = now() - interval '31 days', replay_at = now()",
    )
    .await
    .unwrap();
    assert_eq!(inbox.archive().await.unwrap(), 0);
    db.execute_unprepared(
        "UPDATE execution_inbox SET completed_at = created_at WHERE status = 'completed'",
    )
    .await
    .unwrap();
    assert_eq!(inbox.archive().await.unwrap(), 0);
    db.execute_unprepared("DELETE FROM result_outbox")
        .await
        .unwrap();
    let (archived, redelivery) = tokio::join!(inbox.archive(), inbox.receive(&first));
    assert_eq!(archived.unwrap(), 1);
    redelivery.unwrap();
    assert_eq!(inbox.archive().await.unwrap(), 0);

    inbox.receive(&first).await.unwrap();
    let mut changed = first.clone();
    changed.code.text.push('x');
    for conflict in [changed, job(3, "a", 1), job(1, "b", 1)] {
        assert!(matches!(
            inbox.receive(&conflict).await,
            Err(InboxError::Conflict)
        ));
    }
    assert_eq!(stored_job::Entity::find().count(db).await.unwrap(), 1);
    assert!(claim_gap(db).await.unwrap().is_none());
    assert_eq!(context.execute_next().await.unwrap(), Some(next.id));
    assert_eq!(*context.executor.jobs.lock().unwrap(), [first, next]);
    context.finish().await;
}
