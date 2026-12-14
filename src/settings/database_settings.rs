use serde::Deserialize;

#[derive(Deserialize)]
pub struct DatabaseSettings {
    pub worker_database_url: String,
}

impl DatabaseSettings {
    pub fn load() -> Result<Self, envy::Error> {
        envy::from_env()
    }
}
