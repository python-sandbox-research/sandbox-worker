use crate::support::{integration_context::IntegrationContext, job::job};
use sandbox_framework::session::session_state::SessionState;
use sandbox_worker::infrastructure::db::model::{job as stored_job, session};
use sandbox_worker::infrastructure::db::repository::session_states::SessionStates;
use sea_orm::{ConnectionTrait, EntityTrait, TransactionTrait};

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ; run make test"]
async fn session_state_commits_with_completion_and_survives_reconnection() {
    let mut context = IntegrationContext::new().await;
    let initial: SessionState = [
        ("counter".into(), b"0".to_vec()),
        ("secret".into(), b"hidden".to_vec()),
    ]
    .into();
    let tx = context.inbox.db.begin().await.unwrap();
    SessionStates::save(&tx, "session", &initial).await.unwrap();
    tx.commit().await.unwrap();
    context.inbox.receive(&job(1, "session", 1)).await.unwrap();
    context.inbox.receive(&job(2, "session", 2)).await.unwrap();
    context.changes.updates = [("counter".into(), b"1".to_vec())].into();

    // Fail completion after the state write: both changes must roll back.
    context.inbox.db.execute_unprepared(
        "ALTER TABLE execution_inbox ADD CONSTRAINT reject_completion CHECK (status = 'pending')",
    ).await.unwrap();
    assert!(context.dispatcher().execute_next().await.is_err());
    let saved = session::Entity::find_by_id("session")
        .one(&context.inbox.db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.state, serde_json::to_value(&initial).unwrap());
    let first = stored_job::Entity::find_by_id(1)
        .one(&context.inbox.db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.status, "pending");
    context
        .inbox
        .db
        .execute_unprepared("ALTER TABLE execution_inbox DROP CONSTRAINT reject_completion")
        .await
        .unwrap();

    assert_eq!(context.dispatcher().execute_next().await.unwrap(), Some(1));
    let first = stored_job::Entity::find_by_id(1)
        .one(&context.inbox.db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.status, "mocked");

    let reconnected = context.reconnect().await;
    let old = std::mem::replace(&mut context.inbox, reconnected);
    old.db.close().await.unwrap();
    context.changes.updates = [("total".into(), b"42".to_vec())].into();
    assert_eq!(context.dispatcher().execute_next().await.unwrap(), Some(2));
    let saved = session::Entity::find_by_id("session")
        .one(&context.inbox.db)
        .await
        .unwrap()
        .unwrap();
    let expected: SessionState = [
        ("counter".into(), b"1".to_vec()),
        ("secret".into(), b"hidden".to_vec()),
        ("total".into(), b"42".to_vec()),
    ]
    .into();
    assert_eq!(saved.state, serde_json::to_value(expected).unwrap());
    assert_eq!(context.dispatcher().execute_next().await.unwrap(), None);
    context.finish().await;
}
