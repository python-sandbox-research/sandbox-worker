use sandbox_framework::analysis::code_analyzer::CodeAnalyzer;
use sandbox_framework::execution::process_execution::ProcessExecution;
use sandbox_framework::session::state_controller::StateController;
use sandbox_worker::error::Error;
use sandbox_worker::infrastructure::db::connect::connect;
use sandbox_worker::infrastructure::db::repository::inbox::Inbox;
use sandbox_worker::infrastructure::dispatcher::Dispatcher;
use sandbox_worker::infrastructure::messaging::rabbitmq::consumer::RabbitConsumer;
use sandbox_worker::infrastructure::mocks::mock_executor::MockExecutor;
use sandbox_worker::settings::worker_settings::WorkerSettings;
use sandbox_worker::shutdown::shutdown;

#[tokio::main]
async fn main() -> Result<(), Error> {
    let settings = WorkerSettings::load()?;
    let inbox = Inbox {
        db: connect(&settings.worker_database_url).await?,
    };
    let dispatcher = Dispatcher {
        inbox: inbox.clone(),
        process: ProcessExecution::new(
            Box::new(CodeAnalyzer::default()),
            Box::new(StateController::default()),
            Box::new(MockExecutor),
        ),
    };
    tokio::select! {
        _ = RabbitConsumer::run(&settings.amqp_url, &settings.execution_queue, &inbox) => {},
        _ = dispatcher.run() => {},
        _ = shutdown() => {},
    }
    Ok(())
}
