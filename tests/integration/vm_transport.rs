use crate::support::{integration_context::integration_context, job::job};
use sandbox_framework::{
    analysis::code_analyzer::CodeAnalyzer, sandbox, session::state_controller::StateController,
};
use sandbox_worker::executions::application::use_cases::execute_next_job::ExecuteNextJob;
use sandbox_worker::executions::infrastructure::{
    db::model::job as stored_job, messaging::rabbitmq::vm_executor::connect_executor,
};
use sea_orm::EntityTrait;

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ"]
async fn unrouted_vm_request_does_not_consume_job_attempts() {
    let context = integration_context().await;

    let command = job(1, "session", 1);
    context.inbox.receive(&command).await.unwrap();
    let vm = connect_executor(
        &context.amqp_url,
        &format!("{}.vm", context.queue),
        context.inbox.db.clone(),
    )
    .await
    .unwrap();
    let executor = ExecuteNextJob {
        store: context.repository(),
        sandbox: sandbox(CodeAnalyzer::default(), StateController, vm),
    };
    let error = executor.execute().await.unwrap_err();
    assert!(matches!(
        error,
        sandbox_worker::executions::application::application_error::ApplicationError::Transport(_)
    ));
    assert!(error.to_string().contains("VM request was not confirmed"));
    let saved = stored_job::Entity::find_by_id(command.id)
        .one(&context.inbox.db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.failed_attempts, 0);
    assert_eq!(executor.execute().await.unwrap(), None);
    context.make_ready(command.id).await;
    assert_eq!(context.execute_next().await.unwrap(), Some(command.id));
    context.finish().await;
}
