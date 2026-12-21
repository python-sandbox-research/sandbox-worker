use crate::support::{integration_context::integration_context, job::job};
use sandbox_worker::executions::infrastructure::db::model::result_outbox;
use sea_orm::{ConnectionTrait, EntityTrait};
use std::sync::atomic::Ordering;

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ; run make test"]
async fn exhausted_job_retries_only_the_result_after_outbox_failure() {
    let context = integration_context().await;
    let first = job(1, "a", 1);
    context.inbox.receive(&first).await.unwrap();
    context.executor.fail.store(true, Ordering::SeqCst);
    for _ in 0..5 {
        assert!(context.execute_next().await.is_err());
        context.make_ready(first.id).await;
    }
    context.executor.fail.store(false, Ordering::SeqCst);
    let db = &context.inbox.db;
    db.execute_unprepared("ALTER TABLE result_outbox ADD CONSTRAINT reject_insert CHECK (false)")
        .await
        .unwrap();
    assert!(context.execute_next().await.is_err());
    db.execute_unprepared("ALTER TABLE result_outbox DROP CONSTRAINT reject_insert")
        .await
        .unwrap();
    context.make_ready(first.id).await;
    assert_eq!(context.execute_next().await.unwrap(), Some(first.id));
    assert!(context.executor.jobs.lock().unwrap().is_empty());
    let message = result_outbox::Entity::find()
        .one(db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(message.payload["exit_code"], 126);
    context.finish().await;
}
