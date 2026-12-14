use crate::support::integration_context::IntegrationContext;
use crate::support::{phase::Phase, pipeline_probe::PipelineProbe};
use sandbox_worker::application::ports::execution_store::ExecutionStore;
use sandbox_worker::application::ports::execution_transaction::ExecutionTransaction;
use sandbox_worker::application::use_cases::execute_next_job::ExecuteNextJob;

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ; run make test"]
async fn failures_and_timeout_produce_no_state_update_and_stop_dependent_stages() {
    let context = IntegrationContext::new().await;
    let mut probe = PipelineProbe::new(None);
    probe.seed(&context.inbox).await;
    let stages = [
        Phase::Analyze,
        Phase::Prepare,
        Phase::Execute,
        Phase::FileAccess,
        Phase::Validate,
        Phase::Apply,
    ];
    for (index, phase) in stages.iter().enumerate() {
        probe.failure = Some(*phase);
        probe.events.get_mut().unwrap().clear();
        let run = ExecuteNextJob::new(context.inbox.clone(), &probe, &probe, &probe);
        assert!(run.execute().await.is_err());
        assert_eq!(*probe.events.lock().unwrap(), stages[..=index]);
        let mut tx = context.inbox.begin().await.unwrap();
        assert_eq!(tx.next_ready().await.unwrap().as_ref(), Some(&probe.job));
        assert_eq!(
            tx.load_state(&probe.job.session_id).await.unwrap(),
            probe.session.state
        );
        tx.rollback().await.unwrap();
    }
    context.finish().await;
}
