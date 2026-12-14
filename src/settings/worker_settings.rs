use serde::Deserialize;
use std::path::PathBuf;

#[derive(Deserialize)]
pub struct WorkerSettings {
    pub worker_database_url: String,
    pub amqp_url: String,
    pub execution_queue: String,
    #[serde(default = "WorkerSettings::default_socket")]
    pub firecracker_socket: PathBuf,
}

impl WorkerSettings {
    fn default_socket() -> PathBuf {
        "/run/firecracker/executor.sock".into()
    }

    pub fn load() -> Result<Self, envy::Error> {
        envy::from_env()
    }
}
