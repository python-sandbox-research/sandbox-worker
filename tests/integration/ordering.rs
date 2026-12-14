use crate::support::{integration_context::IntegrationContext, job::job};
use sandbox_worker::infrastructure::db::model::job as stored_job;
use sea_orm::{EntityTrait, QuerySelect, TransactionTrait};

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ; run make test"]
async fn out_of_order_arrival_and_concurrent_dispatchers_preserve_session_order() {
    let context = IntegrationContext::new().await;
    let mut consumer = context.consumer().await;
    let first = job(9, "a", 1);
    let second = job(2, "a", 2);
    let independent = job(3, "b", 1);
    context.publish(&second).await;
    context.receive(&mut consumer).await.unwrap();
    assert_eq!(context.dispatcher().execute_next().await.unwrap(), None);
    for job in [&first, &independent] {
        context.publish(job).await;
        context.receive(&mut consumer).await.unwrap();
    }
    let lock = context.inbox.db.begin().await.unwrap();
    stored_job::Entity::find_by_id(first.id)
        .lock_exclusive()
        .one(&lock)
        .await
        .unwrap();
    assert_eq!(
        context.dispatcher().execute_next().await.unwrap(),
        Some(independent.id)
    );
    assert_eq!(context.dispatcher().execute_next().await.unwrap(), None);
    lock.rollback().await.unwrap();
    let a = context.dispatcher();
    let b = context.dispatcher();
    let (a_result, b_result) = tokio::join!(a.execute_next(), b.execute_next());
    a_result.unwrap();
    b_result.unwrap();
    while a.execute_next().await.unwrap().is_some() {}
    assert_eq!(
        *context.executor.jobs.lock().unwrap(),
        [independent, first, second]
    );
    drop((a, b, consumer));
    context.finish().await;
}
