use crate::support::{integration_context::integration_context, job::job};
use sandbox_worker::executions::infrastructure::db::repository::claim_result::claim_result;
use sea_orm::{ConnectionTrait, TransactionTrait};
use std::time::Duration;
use tokio::time::timeout;

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ"]
async fn outbox_skips_locks_and_leases_but_preserves_session_order() {
    let context = integration_context().await;
    for command in [job(1, "a", 1), job(2, "a", 2), job(3, "b", 1)] {
        context.inbox.receive(&command).await.unwrap();
        context.execute_next().await.unwrap().unwrap();
    }
    let db = &context.inbox.db;
    let lock = db.begin().await.unwrap();
    lock.execute_unprepared(
        "SELECT sequence FROM result_outbox ORDER BY sequence LIMIT 1 FOR UPDATE",
    )
    .await
    .unwrap();
    let other = timeout(Duration::from_secs(2), claim_result(db))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(other.payload["session_id"], "b");
    lock.rollback().await.unwrap();
    let first = claim_result(db).await.unwrap().unwrap();
    assert_eq!(first.payload["step_number"], 1);
    assert!(claim_result(db).await.unwrap().is_none());
    db.execute_unprepared("UPDATE result_outbox SET available_at = now()")
        .await
        .unwrap();
    let reclaimed = claim_result(db).await.unwrap().unwrap();
    assert_eq!(first.sequence, reclaimed.sequence);
    assert_ne!(first.available_at, reclaimed.available_at);
    context.finish().await;
}
