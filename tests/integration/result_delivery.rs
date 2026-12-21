use crate::support::{integration_context::integration_context, job::job};
use sandbox_worker::executions::application::application_error::ApplicationError;
use sandbox_worker::executions::infrastructure::db::model::job_status::JobStatus;
use sandbox_worker::executions::infrastructure::db::model::{
    job as stored_job, result_outbox, session,
};
use sea_orm::{ConnectionTrait, EntityTrait, PaginatorTrait};
use std::time::Duration;
use tokio::time::timeout;

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ; run make test"]
async fn result_and_job_commit_together_and_unrouted_results_remain_available() {
    let context = integration_context().await;
    let first = job(1, "session", 1);
    context.inbox.receive(&first).await.unwrap();
    let db = &context.inbox.db;
    db.execute_unprepared("ALTER TABLE result_outbox ADD CONSTRAINT reject_insert CHECK (false)")
        .await
        .unwrap();
    assert!(matches!(
        context.execute_next().await,
        Err(ApplicationError::Repository(_))
    ));
    let saved = stored_job::Entity::find_by_id(first.id)
        .one(db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.status, JobStatus::Pending);
    assert_eq!(saved.failed_attempts, 0);
    assert_eq!(session::Entity::find().count(db).await.unwrap(), 0);
    assert_eq!(context.execute_next().await.unwrap(), None);
    context.make_ready(first.id).await;
    db.execute_unprepared("ALTER TABLE result_outbox DROP CONSTRAINT reject_insert")
        .await
        .unwrap();
    assert_eq!(context.execute_next().await.unwrap(), Some(first.id));

    let poller = context.poller().await;
    context
        .channel
        .queue_delete(
            format!("{}.results", context.queue).into(),
            Default::default(),
        )
        .await
        .unwrap();
    let error = timeout(Duration::from_secs(15), poller.publish_next())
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
    db.execute_unprepared("UPDATE result_outbox SET available_at=now()")
        .await
        .unwrap();
    let reconnected = context.poller().await;
    assert_eq!(reconnected.publish_next().await.unwrap(), Some(first.id));
    assert_eq!(result_outbox::Entity::find().count(db).await.unwrap(), 0);
    let result = context
        .channel
        .basic_get(
            format!("{}.results", context.queue).into(),
            Default::default(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        result.properties.kind().as_ref().unwrap().as_str(),
        "execution.result.v1"
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&result.data).unwrap(),
        message.payload
    );
    result.ack(Default::default()).await.unwrap();
    context.finish().await;
}
