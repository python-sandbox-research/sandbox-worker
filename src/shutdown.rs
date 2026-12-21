use std::time::Duration;
use tokio::signal::unix::{Signal, SignalKind, signal};

pub struct Shutdown {
    interrupt: Signal,
    terminate: Signal,
}

pub fn shutdown() -> std::io::Result<Shutdown> {
    Ok(Shutdown {
        interrupt: signal(SignalKind::interrupt())?,
        terminate: signal(SignalKind::terminate())?,
    })
}

impl Shutdown {
    pub async fn wait(&mut self) {
        tokio::select! {
            _ = self.interrupt.recv() => {},
            _ = self.terminate.recv() => {},
        }
    }

    pub async fn during(&mut self, delay: Duration) -> bool {
        tokio::select! {
            biased;
            _ = self.wait() => true,
            _ = async { if !delay.is_zero() { tokio::time::sleep(delay).await } } => false,
        }
    }
}
