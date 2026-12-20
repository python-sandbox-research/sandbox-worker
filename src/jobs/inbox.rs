use crate::application::use_cases::execute_next_job::ExecuteNextJob;
use crate::error::Error;
use crate::infrastructure::db::repository::inbox::Inbox;
use crate::infrastructure::messaging::rabbitmq::consumer::connect_consumer;
use crate::infrastructure::messaging::rabbitmq::vm_executor::VmExecutor;
use crate::jobs::receive::receive;
use crate::settings::worker_settings::WorkerSettings;
use lapin::Connection;
use sandbox_framework::Sandbox;
use sandbox_framework::analysis::code_analyzer::CodeAnalyzer;
use sandbox_framework::session::state_controller::StateController;
use sea_orm::DatabaseConnection;
use std::time::Duration;
use tokio::time::timeout;

pub async fn run_inbox(settings: &WorkerSettings, db: &DatabaseConnection) -> Result<(), Error> {
    let executor = VmExecutor {
        connection: Connection::connect(&settings.vm_amqp_url, Default::default()).await?,
        queue: settings.vm_request_queue.clone(),
    };
    let execute_next = ExecuteNextJob {
        store: Inbox { db: db.clone() },
        sandbox: Sandbox::new(CodeAnalyzer::default(), StateController, executor),
    };
    let mut consumer = None;
    loop {
        if execute_next.execute().await?.is_some() {
            continue;
        }
        let source = match &mut consumer {
            Some(active) => active,
            None => consumer
                .insert(connect_consumer(&settings.amqp_url, &settings.execution_queue).await?),
        };
        if let Ok(delivery) = timeout(Duration::from_millis(200), source.next()).await {
            receive(&execute_next.store, source, delivery?).await?;
        }
    }
}
