use serde::Deserialize;

#[derive(Deserialize)]
pub struct ExecutorSettings {
    pub worker_database_url: String,
    pub vm_amqp_url: String,
    pub vm_request_queue: String,
    pub vm_result_queue: String,
    pub database_max_connections: Option<std::num::NonZeroU32>,
}

impl ExecutorSettings {
    pub fn validate(&self) -> Result<(), crate::error::Error> {
        if self.vm_request_queue == self.vm_result_queue {
            return Err("VM queues must be distinct".into());
        }
        Ok(())
    }
}
