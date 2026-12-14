use crate::support::integration_context::IntegrationContext;
use crate::support::{phase::Phase, pipeline_probe::PipelineProbe};
use sandbox_worker::application::ports::execution_store::ExecutionStore;
use sandbox_worker::application::ports::execution_transaction::ExecutionTransaction;
use sandbox_worker::application::use_cases::execute_next_job::ExecuteNextJob;

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ; run make test"]
async fn stages_exchange_data_and_a_denied_file_request_does_not_reject_the_step() {
    let context = IntegrationContext::new().await;
    let probe = PipelineProbe::new(None);
    probe.seed(&context.inbox).await;
    let run = ExecuteNextJob::new(context.inbox.clone(), &probe, &probe, &probe);
    assert_eq!(run.execute().await.unwrap(), Some(probe.job.id));
    assert_eq!(run.execute().await.unwrap(), None);
    let mut tx = context.inbox.begin().await.unwrap();
    let state = tx.load_state(&probe.job.session_id).await.unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(state["price"], b"11");
    assert_eq!(state["secret"], b"hidden");
    assert_eq!(
        *probe.events.lock().unwrap(),
        [
            Phase::Analyze,
            Phase::Prepare,
            Phase::Execute,
            Phase::FileAccess,
            Phase::Validate,
            Phase::Apply
        ]
    );
    context.finish().await;
}
