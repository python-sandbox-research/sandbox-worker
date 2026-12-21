use sandbox_framework::{
    analysis::code_analyzer::CodeAnalyzer, sandbox, session::state_controller::StateController,
};
use sandbox_worker::error::Error;
use sandbox_worker::executions::application::use_cases::execute_next_job::ExecuteNextJob;
use sandbox_worker::executions::infrastructure::db::connect::connect;
use sandbox_worker::executions::infrastructure::db::repository::postgres_execution_repository::PostgresExecutionRepository;
use sandbox_worker::executions::infrastructure::executor::poller::run_executor;
use sandbox_worker::executions::infrastructure::messaging::rabbitmq::vm_executor::connect_executor;
use sandbox_worker::retry::retry;
use sandbox_worker::settings::executor_settings::ExecutorSettings;

pub async fn bootstrap(settings: ExecutorSettings) -> Result<(), Error> {
    settings.validate()?;
    let db = connect(
        &settings.worker_database_url,
        settings.database_max_connections,
    )
    .await?;
    retry(async |stop| {
        let executor = connect_executor(
            &settings.vm_amqp_url,
            &settings.vm_request_queue,
            db.clone(),
        )
        .await?;
        let status = executor.connection.status().clone();
        let execute_next = ExecuteNextJob {
            store: PostgresExecutionRepository { db: db.clone() },
            sandbox: sandbox(CodeAnalyzer::default(), StateController, executor),
        };
        run_executor(&execute_next, &status, stop).await
    })
    .await
}
