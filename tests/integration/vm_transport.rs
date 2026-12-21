use crate::support::{integration_context::IntegrationContext, job::job};
use lapin::Connection;
use sandbox_framework::{
    Sandbox, analysis::code_analyzer::CodeAnalyzer, session::state_controller::StateController,
};
use sandbox_worker::application::use_cases::execute_next_job::ExecuteNextJob;
use sandbox_worker::infrastructure::{
    db::model::job as stored_job, messaging::rabbitmq::vm_executor::VmExecutor,
};
use sea_orm::EntityTrait;

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ"]
async fn unrouted_vm_request_does_not_consume_job_attempts() {
    let context = IntegrationContext::new().await;
    let settings = context.settings();
    let command = job(1, "session", 1);
    context.inbox.receive(&command).await.unwrap();
    let vm = VmExecutor {
        connection: Connection::connect(&settings.vm_amqp_url, Default::default())
            .await
            .unwrap(),
        queue: settings.vm_request_queue,
    };
    let executor = ExecuteNextJob {
        store: context.inbox.clone(),
        sandbox: Sandbox::new(CodeAnalyzer::default(), StateController, vm),
    };
    let error = executor.execute().await.unwrap_err();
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
