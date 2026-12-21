use serde::Deserialize;

#[derive(Deserialize)]
pub struct ExecutorSettings {
    pub worker_database_url: String,
    pub vm_amqp_url: String,
    pub vm_request_queue: String,
    pub database_max_connections: Option<std::num::NonZeroU32>,
}
