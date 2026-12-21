use crate::support::{integration_context::integration_context, job::job};
use lapin::BasicProperties;
use sandbox_framework::{
    analysis::code_analyzer::CodeAnalyzer, sandbox, session::state_controller::StateController,
};
use sandbox_worker::error::Error;
use sandbox_worker::executions::application::use_cases::execute_next_job::ExecuteNextJob;
use sandbox_worker::executions::infrastructure::db::model::{
    job as stored_job, job_status::JobStatus, result_outbox, vm_result_inbox,
};
use sandbox_worker::executions::infrastructure::db::repository::vm_result_repository::VmResultRepository;
use sandbox_worker::executions::infrastructure::messaging::rabbitmq::vm_executor::connect_executor;
use sandbox_worker::executions::infrastructure::messaging::rabbitmq::vm_result_consumer::{
    connect_vm_results, receive,
};
use sea_orm::{EntityTrait, PaginatorTrait};
use serde_json::json;
use std::time::Duration;
use tokio::time::timeout;

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ"]
async fn vm_results_survive_executor_restart_and_only_wake_the_matching_job_once()
-> Result<(), Error> {
    let context = integration_context().await;
    let db = &context.inbox.db;
    let first = job(1, "a", 1);
    let second = job(2, "b", 1);
    let queue = format!("{}.results", context.queue);
    let mut consumer = connect_vm_results(&context.amqp_url, &queue).await?;
    let results = VmResultRepository { db: db.clone() };
    let executor = || async {
        let vm = connect_executor(&context.amqp_url, &context.queue, db.clone()).await?;
        Ok::<_, Error>(ExecuteNextJob {
            store: context.repository(),
            sandbox: sandbox(CodeAnalyzer::default(), StateController, vm),
        })
    };
    let original = executor().await?;
    for command in [&first, &second] {
        context.inbox.receive(command).await.unwrap();
        assert_eq!(original.execute().await?, Some(command.id));
        let request = context
            .channel
            .basic_get(context.queue.clone().into(), Default::default())
            .await?
            .unwrap();
        assert!(request.properties.reply_to().is_none());
        assert_eq!(
            request.properties.message_id().as_ref().unwrap().as_str(),
            command.id.to_string()
        );
        request.ack(Default::default()).await?;
    }
    drop(original);
    let resumed = executor().await?;
    assert_eq!(resumed.execute().await?, None);
    for (attempt, text) in [
        (first.id, "invalid"),
        (second.id, "42"),
        (second.id, "42"),
        (second.id, "conflict"),
    ] {
        let payload = serde_json::to_vec(&json!({
            "execution_id":second.id, "attempt_id":attempt, "stdout":text, "stderr":"", "exit_code":0
        }))?;
        context
            .channel
            .basic_publish(
                "".into(),
                queue.clone().into(),
                Default::default(),
                &payload,
                BasicProperties::default()
                    .with_type("execution.finished.v1".into())
                    .with_content_type("application/json".into())
                    .with_message_id(second.id.to_string().into()),
            )
            .await?
            .await?;
        let delivery = timeout(Duration::from_secs(5), consumer.next()).await??;
        receive(&results, delivery).await?;
        if text == "invalid" {
            assert_eq!(resumed.execute().await?, None);
        }
    }
    assert_eq!(resumed.execute().await?, Some(second.id));
    assert_eq!(resumed.execute().await?, None);
    let completed = stored_job::Entity::find_by_id(second.id)
        .one(db)
        .await?
        .unwrap();
    assert_eq!(completed.status, JobStatus::Completed);
    assert_eq!(completed.failed_attempts, 0);
    assert!(
        vm_result_inbox::Entity::find_by_id(first.id)
            .one(db)
            .await?
            .unwrap()
            .payload
            .is_none()
    );
    assert_eq!(result_outbox::Entity::find().count(db).await?, 1);
    let result = result_outbox::Entity::find().one(db).await?.unwrap();
    assert_eq!(result.payload["stdout"], "42");
    assert!(
        context
            .channel
            .basic_get(context.queue.clone().into(), Default::default())
            .await?
            .is_none()
    );
    drop(resumed);
    context.finish().await;
    Ok(())
}
