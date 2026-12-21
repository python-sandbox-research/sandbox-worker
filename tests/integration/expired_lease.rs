use crate::support::{integration_context::IntegrationContext, job::job};
use sandbox_worker::application::ports::{
    execution_store::ExecutionStore, execution_transaction::ExecutionTransaction,
};

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ"]
async fn previous_executor_cannot_complete_or_defer_a_reclaimed_job() {
    let context = IntegrationContext::new().await;
    let first = job(1, "a", 1);
    context.inbox.receive(&first).await.unwrap();
    let mut tx = context.inbox.begin().await.unwrap();
    let (_, _, old) = tx.next_ready().await.unwrap().unwrap();
    tx.commit().await.unwrap();
    assert_eq!(context.execute_next().await.unwrap(), None);

    context.make_ready(first.id).await;
    let mut tx = context.inbox.begin().await.unwrap();
    let (_, _, new) = tx.next_ready().await.unwrap().unwrap();
    assert_ne!(old, new);
    tx.commit().await.unwrap();
    let mut stale = context.inbox.begin().await.unwrap();
    assert!(stale.complete(first.id, old).await.is_err());
    assert!(stale.defer(first.id, old, 1, 0).await.is_err());
    stale.commit().await.unwrap();
    assert_eq!(context.execute_next().await.unwrap(), None);
    context.finish().await;
}
