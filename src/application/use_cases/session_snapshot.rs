use crate::error::Error;
use sandbox_framework::session::{
    session_context::SessionContext, session_repository::SessionRepository,
};

#[derive(Default)]
pub(super) struct SessionSnapshot {
    pub original: Option<SessionContext>,
    pub updated: Option<SessionContext>,
}

impl SessionRepository for SessionSnapshot {
    async fn load(&mut self, _: &str) -> Result<Option<SessionContext>, Error> {
        Ok(self.original.clone())
    }

    async fn save(&mut self, _: &str, session: &SessionContext) -> Result<(), Error> {
        self.updated = Some(session.clone());
        Ok(())
    }
}
