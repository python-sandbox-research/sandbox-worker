use serde::Deserialize;

#[derive(Deserialize)]
pub struct DatabaseSettings {
    pub worker_database_url: String,
    pub database_max_connections: Option<std::num::NonZeroU32>,
}
