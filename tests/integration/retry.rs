use crate::support::{integration_context::IntegrationContext, job::job};
use std::sync::atomic::Ordering;

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ; run make test"]
async fn executor_failure_leaves_the_step_pending_and_blocks_its_successor() {
    let context = IntegrationContext::new().await;
    context.inbox.receive(&job(1, "session", 1)).await.unwrap();
    context.inbox.receive(&job(2, "session", 2)).await.unwrap();
    context.executor.fail.store(true, Ordering::SeqCst);
    assert!(context.dispatcher().execute_next().await.is_err());
    assert!(context.executor.jobs.lock().unwrap().is_empty());
    context.executor.fail.store(false, Ordering::SeqCst);
    assert_eq!(context.dispatcher().execute_next().await.unwrap(), Some(1));
    assert_eq!(context.dispatcher().execute_next().await.unwrap(), Some(2));
    assert_eq!(context.dispatcher().execute_next().await.unwrap(), None);
    context.finish().await;
}
