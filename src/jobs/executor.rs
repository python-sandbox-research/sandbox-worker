use crate::application::use_cases::execute_next_job::ExecuteNextJob;
use crate::error::Error;
use crate::infrastructure::db::repository::inbox::Inbox;
use crate::infrastructure::messaging::rabbitmq::vm_executor::VmExecutor;
use crate::settings::worker_settings::WorkerSettings;
use lapin::Connection;
use sandbox_framework::Sandbox;
use sandbox_framework::analysis::code_analyzer::CodeAnalyzer;
use sandbox_framework::session::state_controller::StateController;
use sea_orm::DatabaseConnection;
use std::time::Duration;
use tokio::time::sleep;

pub async fn run_executor(settings: &WorkerSettings, db: &DatabaseConnection) -> Result<(), Error> {
    let executor = VmExecutor {
        connection: Connection::connect(&settings.vm_amqp_url, Default::default()).await?,
        queue: settings.vm_request_queue.clone(),
    };
    let status = executor.connection.status().clone();
    let execute_next = ExecuteNextJob {
        store: Inbox { db: db.clone() },
        sandbox: Sandbox::new(CodeAnalyzer::default(), StateController, executor),
    };
    while status.connected() {
        match execute_next.execute().await {
            Ok(Some(_)) => continue,
            Ok(None) => {}
            Err(error) => eprintln!("Execution failed: {error}"),
        }
        sleep(Duration::from_millis(200)).await;
    }
    Err("VM connection closed".into())
}
