use crate::support::{integration_context::integration_context, job::job};
use sandbox_worker::executions::infrastructure::db::{
    errors::inbox_error::InboxError,
    model::{job as stored_job, receipt},
    repository::claim_gap::claim_gap,
};
use sea_orm::{ConnectionTrait, EntityTrait, PaginatorTrait};
use sha2::{Digest, Sha256};

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ"]
async fn cleanup_preserves_delivery_deduplication_and_step_order() {
    let context = integration_context().await;
    let inbox = &context.inbox;
    let mut first = job(1, "a", 1);
    first.code.text = "print(\"привет\", \"C:\\tmp\")\n".into();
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
    db.execute_unprepared(
        "ALTER TABLE execution_receipts ADD CONSTRAINT reject_archive CHECK (false)",
    )
    .await
    .unwrap();
    assert!(inbox.archive().await.is_err());
    assert_eq!(stored_job::Entity::find().count(db).await.unwrap(), 2);
    db.execute_unprepared("ALTER TABLE execution_receipts DROP CONSTRAINT reject_archive")
        .await
        .unwrap();
    let (archived, redelivery) = tokio::join!(inbox.archive(), inbox.receive(&first));
    assert_eq!(archived.unwrap(), 1);
    redelivery.unwrap();
    assert_eq!(inbox.archive().await.unwrap(), 0);

    let saved = receipt::Entity::find_by_id(first.id)
        .one(db)
        .await
        .unwrap()
        .unwrap();
    // Text produced by the original PostgreSQL archive for this command.
    let legacy = r#"["print(\"привет\", \"C:\\tmp\")\n", "python", "3.15"]"#;
    assert_eq!(saved.fingerprint, Sha256::digest(legacy)[..]);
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
