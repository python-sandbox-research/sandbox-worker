use serde::Deserialize;

#[derive(Deserialize)]
pub struct MessagingSettings {
    pub worker_database_url: String,
    pub amqp_url: String,
    pub execution_queue: String,
    pub database_max_connections: Option<std::num::NonZeroU32>,
}
