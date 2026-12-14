use crate::support::{integration_context::IntegrationContext, job::job};
use std::sync::atomic::Ordering;

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ; run make test"]
async fn executor_failure_leaves_the_step_pending_and_blocks_its_successor() {
    let context = IntegrationContext::new().await;
    let first = job(9, "session", 1);
    let second = job(2, "session", 2);
    context.inbox.receive(&first).await.unwrap();
    context.inbox.receive(&second).await.unwrap();
    context.executor.fail.store(true, Ordering::SeqCst);
    assert!(context.dispatcher().execute_next().await.is_err());
    assert!(context.executor.jobs.lock().unwrap().is_empty());
    context.executor.fail.store(false, Ordering::SeqCst);
    assert_eq!(
        context.dispatcher().execute_next().await.unwrap(),
        Some(first.id)
    );
    assert_eq!(
        context.dispatcher().execute_next().await.unwrap(),
        Some(second.id)
    );
    assert_eq!(context.dispatcher().execute_next().await.unwrap(), None);
    context.finish().await;
}
