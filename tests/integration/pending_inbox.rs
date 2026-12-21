use crate::support::{integration_context::integration_context, job::job};
use futures_util::TryStreamExt;
use sandbox_framework::{
    analysis::code_analyzer::CodeAnalyzer, sandbox, session::state_controller::StateController,
};
use sandbox_worker::executions::application::use_cases::execute_next_job::ExecuteNextJob;
use sandbox_worker::executions::infrastructure::executor::poller::run_executor;
use sandbox_worker::executions::infrastructure::messaging::rabbitmq::vm_executor::connect_executor;
use sea_orm::ConnectionTrait;
use serde_json::Value;
use std::time::Duration;
use tokio::time::timeout;

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ"]
async fn saved_job_reaches_vm_queue_before_waiting_for_new_commands() {
    let context = integration_context().await;
    let pending = job(1, "session", 1);
    context.inbox.receive(&pending).await.unwrap();
    let mut stop = sandbox_worker::shutdown::shutdown().unwrap();
    let vm = connect_executor(&context.amqp_url, &context.queue, context.inbox.db.clone())
        .await
        .unwrap();
    let status = vm.connection.status().clone();
    let execute_next = ExecuteNextJob {
        store: context.repository(),
        sandbox: sandbox(CodeAnalyzer::default(), StateController, vm),
    };
    let mut requests = context
        .channel
        .basic_consume(
            context.queue.clone().into(),
            "".into(),
            Default::default(),
            Default::default(),
        )
        .await
        .unwrap();

    let check = async {
        let delivery = requests.try_next().await.unwrap().unwrap();
        context
            .inbox
            .db
            .execute_unprepared("SELECT id FROM execution_inbox FOR UPDATE NOWAIT")
            .await
            .unwrap();
        assert_eq!(context.execute_next().await.unwrap(), None);
        delivery
    };
    let delivery = tokio::select! {
        result = run_executor(&execute_next, &status, &mut stop) => panic!("Executor stopped: {result:?}"),
        result = timeout(Duration::from_secs(10), check) => result.unwrap(),
    };
    let request: Value = serde_json::from_slice(&delivery.data).unwrap();
    assert_eq!(request["execution_id"], pending.id.to_string());
    assert_eq!(request["code"], pending.code.text);
    delivery.ack(Default::default()).await.unwrap();
    context.finish().await;
}
