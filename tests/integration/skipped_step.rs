use crate::support::{integration_context::integration_context, job::job};
use sandbox_worker::executions::application::ports::execution_store::ExecutionStore;
use sandbox_worker::executions::application::ports::execution_transaction::ExecutionTransaction;
use sandbox_worker::executions::infrastructure::db::model::{
    job as stored_job, job_status::JobStatus,
};
use sea_orm::{ActiveModelTrait, ConnectionTrait, Set};

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ; run make test"]
async fn skipped_step_stays_skipped_and_releases_its_successor() {
    let context = integration_context().await;
    let first = job(1, "session", 1);
    let second = job(2, "session", 2);
    context.inbox.receive(&first).await.unwrap();
    let mut claim = context.repository().begin().await.unwrap();
    let (_, _, lease) = claim.next_ready().await.unwrap().unwrap();
    claim.commit().await.unwrap();
    stored_job::ActiveModel {
        id: Set(first.id),
        status: Set(JobStatus::Skipped),
        ..Default::default()
    }
    .update(&context.inbox.db)
    .await
    .unwrap();

    context.inbox.receive(&first).await.unwrap();
    context.inbox.receive(&second).await.unwrap();
    {
        let mut tx = context.repository().begin().await.unwrap();
        assert!(tx.complete(first.id, lease).await.is_err());
    }

    context
        .inbox
        .db
        .execute_unprepared("UPDATE execution_inbox SET created_at = now() - interval '31 days'")
        .await
        .unwrap();
    assert_eq!(context.inbox.archive().await.unwrap(), 1);
    context.inbox.receive(&first).await.unwrap();
    assert_eq!(context.execute_next().await.unwrap(), Some(second.id));
    assert_eq!(*context.executor.jobs.lock().unwrap(), [second]);
    context.finish().await;
}
