use sandbox_framework::analysis::code_analyzer::CodeAnalyzer;
use sandbox_framework::session::state_controller::StateController;
use sandbox_worker::application::use_cases::execute_next_job::ExecuteNextJob;
use sandbox_worker::infrastructure::db::repository::inbox::Inbox;
use sandbox_worker::infrastructure::firecracker::executor::FirecrackerExecutor;
use sandbox_worker::infrastructure::firecracker::launcher_client::LauncherClient;
use std::path::PathBuf;
use std::time::Duration;
use tokio::time::sleep;

pub async fn run_dispatcher(inbox: Inbox, socket: PathBuf) {
    let execute_next = ExecuteNextJob::new(
        inbox,
        CodeAnalyzer::default(),
        StateController::default(),
        FirecrackerExecutor {
            client: LauncherClient { socket },
        },
    );
    loop {
        match execute_next.execute().await {
            Ok(Some(id)) => println!("Completed execution {id}"),
            Ok(None) => sleep(Duration::from_millis(200)).await,
            Err(error) => {
                eprintln!("Execution remains pending, will retry: {error}");
                sleep(Duration::from_secs(1)).await;
            }
        }
    }
}
