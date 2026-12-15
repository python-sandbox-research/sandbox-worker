use crate::error::Error;
use crate::infrastructure::db::model::session;
use sandbox_framework::session::session_context::SessionContext;
use sea_orm::sea_query::OnConflict;
use sea_orm::{DatabaseTransaction, EntityTrait, QuerySelect, Set};

pub struct SessionStates;

impl SessionStates {
    pub async fn load(
        tx: &DatabaseTransaction,
        session_id: &str,
    ) -> Result<Option<SessionContext>, Error> {
        let stored = session::Entity::find_by_id(session_id)
            .lock_exclusive()
            .one(tx)
            .await?;
        stored
            .map(|row| {
                Ok(SessionContext {
                    state: serde_json::from_value(row.state)?,
                    permissions: serde_json::from_value(row.permissions)?,
                })
            })
            .transpose()
    }

    pub async fn save(
        tx: &DatabaseTransaction,
        session_id: &str,
        session: &SessionContext,
    ) -> Result<(), Error> {
        session::Entity::insert(session::ActiveModel {
            session_id: Set(session_id.into()),
            state: Set(serde_json::to_value(&session.state)?),
            permissions: Set(serde_json::to_value(&session.permissions)?),
        })
        .on_conflict(
            OnConflict::column(session::Column::SessionId)
                .update_columns([session::Column::State, session::Column::Permissions])
                .to_owned(),
        )
        .exec_without_returning(tx)
        .await?;
        Ok(())
    }
}
