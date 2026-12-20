use sandbox_worker::error::Error;
use std::time::Duration;
use tokio::time::sleep;

pub async fn retry<F, Fut>(name: &str, job: F)
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<(), Error>>,
{
    loop {
        if let Err(error) = job().await {
            eprintln!("{name} failed, will retry: {error}");
        }
        sleep(Duration::from_secs(1)).await;
    }
}
