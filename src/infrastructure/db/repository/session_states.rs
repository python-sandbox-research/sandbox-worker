use crate::error::Error;
use crate::infrastructure::db::model::session;
use sandbox_framework::session::session_state::SessionState;
use sea_orm::sea_query::OnConflict;
use sea_orm::{DatabaseTransaction, EntityTrait, Set};

pub struct SessionStates;

impl SessionStates {
    pub async fn load(tx: &DatabaseTransaction, session_id: &str) -> Result<SessionState, Error> {
        match session::Entity::find_by_id(session_id).one(tx).await? {
            Some(model) => Ok(serde_json::from_value(model.state)?),
            None => Ok(SessionState::default()),
        }
    }

    pub async fn save(
        tx: &DatabaseTransaction,
        session_id: &str,
        state: &SessionState,
    ) -> Result<(), Error> {
        session::Entity::insert(session::ActiveModel {
            session_id: Set(session_id.into()),
            state: Set(serde_json::to_value(state)?),
        })
        .on_conflict(
            OnConflict::column(session::Column::SessionId)
                .update_column(session::Column::State)
                .to_owned(),
        )
        .exec_without_returning(tx)
        .await?;
        Ok(())
    }
}
