use crate::support::{integration_context::IntegrationContext, job::job};
use sandbox_worker::infrastructure::db::model::job_status::JobStatus;
use sandbox_worker::infrastructure::db::model::{job as stored_job, result_outbox, session};
use sandbox_worker::jobs::run_outbox;
use sea_orm::{ConnectionTrait, EntityTrait, PaginatorTrait};
use std::time::Duration;
use tokio::time::timeout;

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ; run make test"]
async fn result_and_job_commit_together_and_unrouted_results_remain_available() {
    let context = IntegrationContext::new().await;
    let first = job(1, "session", 1);
    context.inbox.receive(&first).await.unwrap();
    let db = &context.inbox.db;
    db.execute_unprepared("ALTER TABLE result_outbox ADD CONSTRAINT reject_insert CHECK (false)")
        .await
        .unwrap();
    assert!(context.execute_next().await.is_err());
    assert_eq!(
        stored_job::Entity::find_by_id(first.id)
            .one(db)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Pending
    );
    assert_eq!(session::Entity::find().count(db).await.unwrap(), 0);
    assert_eq!(context.execute_next().await.unwrap(), None);
    context.make_ready(first.id).await;
    db.execute_unprepared("ALTER TABLE result_outbox DROP CONSTRAINT reject_insert")
        .await
        .unwrap();
    assert_eq!(context.execute_next().await.unwrap(), Some(first.id));

    let error = timeout(Duration::from_secs(15), run_outbox(&context.settings(), db))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.to_string(), "Result publication was not confirmed");
    let message = result_outbox::Entity::find()
        .one(db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(message.execution_id, first.id);
    assert_eq!(message.payload["step_number"], 1);
    assert!(context.execute_next().await.unwrap().is_none());
    context.finish().await;
}
