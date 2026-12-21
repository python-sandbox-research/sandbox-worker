use crate::error::Error;
use sandbox_framework::session::{
    session_context::SessionContext, session_repository::SessionRepository,
};

pub struct SessionSnapshot<'a> {
    pub original: Option<&'a SessionContext>,
    pub updated: &'a mut Option<SessionContext>,
}

impl SessionRepository for SessionSnapshot<'_> {
    async fn load(&mut self, _: &str) -> Result<Option<SessionContext>, Error> {
        Ok(self.original.cloned())
    }

    async fn save(&mut self, _: &str, session: &SessionContext) -> Result<(), Error> {
        *self.updated = (self.original.unwrap_or(&SessionContext::default()) != session)
            .then(|| session.clone());
        Ok(())
    }
}
