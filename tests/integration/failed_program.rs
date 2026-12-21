use crate::support::{integration_context::integration_context, job::job};
use sandbox_worker::executions::infrastructure::db::model::{result_outbox, session};
use sea_orm::{EntityTrait, PaginatorTrait};

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ; run make test"]
async fn invalid_changes_roll_back_but_timeout_completes_without_saving_state() {
    let mut context = integration_context().await;
    let first = job(1, "session", 1);
    let second = job(2, "session", 2);
    context.inbox.receive(&first).await.unwrap();
    context.inbox.receive(&second).await.unwrap();
    context.executor.result.projection = [("secret".into(), b"unexpected".to_vec())].into();
    let db = &context.inbox.db;
    assert!(context.execute_next().await.is_err());
    assert_eq!(result_outbox::Entity::find().count(db).await.unwrap(), 0);
    assert_eq!(session::Entity::find().count(db).await.unwrap(), 0);

    context.executor.result.exit_code = 124;
    context.executor.result.stderr = "Execution timed out".into();
    context.make_ready(first.id).await;
    assert_eq!(context.execute_next().await.unwrap(), Some(first.id));
    assert_eq!(session::Entity::find().count(db).await.unwrap(), 0);
    let message = result_outbox::Entity::find()
        .one(db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(message.execution_id, first.id);
    assert_eq!(message.payload["exit_code"], 124);
    assert_eq!(message.payload["stderr"], "Execution timed out");
    assert!(message.payload.get("projection").is_none());

    context.executor.result = Default::default();
    assert_eq!(context.execute_next().await.unwrap(), Some(second.id));
    assert_eq!(session::Entity::find().count(db).await.unwrap(), 0);
    context.finish().await;
}
