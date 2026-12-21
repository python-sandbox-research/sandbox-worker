use serde::Deserialize;

#[derive(Deserialize)]
pub struct DatabaseSettings {
    pub worker_database_url: String,
}
