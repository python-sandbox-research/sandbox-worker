use sandbox_framework::code::source_code::SourceCode;
use sandbox_worker::infrastructure::firecracker::launcher_client::LauncherClient;
use sandbox_worker::settings::worker_settings::WorkerSettings;

#[tokio::test]
#[ignore = "requires the Firecracker launcher; run make test"]
async fn unavailable_runtime_returns_the_launcher_error() {
    let client = LauncherClient {
        socket: WorkerSettings::load().unwrap().firecracker_socket,
    };
    let code = SourceCode {
        language: "python".into(),
        version: "unavailable".into(),
        text: "print(42)".into(),
    };
    let Err(error) = client.run(&code).await else {
        panic!("launcher accepted an unavailable runtime");
    };
    assert_eq!(error.to_string(), "microVM unavailable");
}
