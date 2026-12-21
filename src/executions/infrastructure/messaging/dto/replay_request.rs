use serde::Serialize;
use uuid::Uuid;

#[derive(Serialize)]
pub struct ReplayRequest {
    pub blocked_execution_id: Uuid,
}
