use crate::error::Error;
use crate::infrastructure::firecracker::guest_output::GuestOutput;
use crate::infrastructure::firecracker::launcher_response::LauncherResponse;
use sandbox_framework::code::source_code::SourceCode;
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::time::timeout;

pub struct LauncherClient {
    pub socket: PathBuf,
}

impl LauncherClient {
    pub async fn run(&self, code: &SourceCode) -> Result<GuestOutput, Error> {
        timeout(Duration::from_secs(30), self.exchange(code)).await?
    }

    async fn exchange(&self, code: &SourceCode) -> Result<GuestOutput, Error> {
        let request = serde_json::json!({
            "language": code.language,
            "version": code.version,
            "code": code.text,
        });
        let mut socket = UnixStream::connect(&self.socket).await?;
        socket.write_all(format!("{request}\n").as_bytes()).await?;

        let mut response = String::new();
        BufReader::new(socket)
            .take(1024 * 1024)
            .read_line(&mut response)
            .await?;
        if !response.ends_with('\n') {
            return Err("Incomplete launcher response".into());
        }
        match serde_json::from_str(&response)? {
            LauncherResponse::Completed(output) => Ok(output),
            LauncherResponse::Unavailable { error } => Err(error.into()),
        }
    }
}
