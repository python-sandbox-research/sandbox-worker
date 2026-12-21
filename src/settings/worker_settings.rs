use serde::Deserialize;

#[derive(Deserialize)]
pub struct WorkerSettings {
    pub worker_database_url: String,
    pub amqp_url: String,
    pub execution_queue: String,
    pub vm_amqp_url: String,
    pub vm_request_queue: String,
}
