use crate::support::{integration_context::IntegrationContext, job::job};
use sandbox_framework::session::session_state::SessionState;
use sandbox_framework::session::{
    access_policy::AccessPolicy, data_access::DataAccess, session_context::SessionContext,
    session_repository::SessionRepository,
};
use sandbox_worker::application::ports::{
    execution_store::ExecutionStore, execution_transaction::ExecutionTransaction,
};
use sandbox_worker::infrastructure::db::model::job_status::JobStatus;
use sandbox_worker::infrastructure::db::model::{job as stored_job, session};
use sea_orm::{ConnectionTrait, EntityTrait};

#[tokio::test]
#[ignore = "requires worker PostgreSQL and RabbitMQ; run make test"]
async fn session_state_commits_with_completion_and_survives_reconnection() {
    let mut context = IntegrationContext::new().await;
    let initial: SessionState = [
        ("counter".into(), b"0".to_vec()),
        ("secret".into(), b"hidden".to_vec()),
    ]
    .into();
    let mut tx = context.inbox.begin().await.unwrap();
    let permissions = AccessPolicy {
        read: vec![DataAccess::Variable("counter".into())],
        write: vec![
            DataAccess::Variable("counter".into()),
            DataAccess::Variable("total".into()),
        ],
        files: Vec::new(),
    };
    tx.save(
        "session",
        &SessionContext {
            state: initial.clone(),
            permissions: permissions.clone(),
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let first = job(9, "session", 1);
    let second = job(2, "session", 2);
    context.inbox.receive(&first).await.unwrap();
    context.inbox.receive(&second).await.unwrap();
    context.analysis.inputs = vec![
        DataAccess::Variable("counter".into()),
        DataAccess::Variable("secret".into()),
    ];
    context.analysis.writes = vec![DataAccess::Variable("counter".into())];
    context.executor.result.projection = [("counter".into(), b"1".to_vec())].into();

    context.inbox.db.execute_unprepared(
        "ALTER TABLE execution_inbox ADD CONSTRAINT reject_completion CHECK (status = 'pending')",
    ).await.unwrap();
    assert!(context.execute_next().await.is_err());
    let saved = session::Entity::find_by_id("session")
        .one(&context.inbox.db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.state, serde_json::to_value(&initial).unwrap());
    let saved_job = stored_job::Entity::find_by_id(first.id)
        .one(&context.inbox.db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved_job.status, JobStatus::Pending);
    context
        .inbox
        .db
        .execute_unprepared("ALTER TABLE execution_inbox DROP CONSTRAINT reject_completion")
        .await
        .unwrap();

    context.make_ready(first.id).await;
    assert_eq!(context.execute_next().await.unwrap(), Some(first.id));
    let saved_job = stored_job::Entity::find_by_id(first.id)
        .one(&context.inbox.db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved_job.status, JobStatus::Completed);

    let reconnected = context.reconnect().await;
    let old = std::mem::replace(&mut context.inbox, reconnected);
    old.db.close().await.unwrap();
    context.analysis.writes = vec![DataAccess::Variable("total".into())];
    context.executor.result.projection = [("total".into(), b"42".to_vec())].into();
    assert_eq!(context.execute_next().await.unwrap(), Some(second.id));
    let saved = session::Entity::find_by_id("session")
        .one(&context.inbox.db)
        .await
        .unwrap()
        .unwrap();
    let plan = context
        .executor
        .plans
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .clone();
    assert_eq!(plan.projection, [("counter".into(), b"1".to_vec())].into());
    assert_eq!(
        saved.permissions,
        serde_json::to_value(permissions).unwrap()
    );
    let expected: SessionState = [
        ("counter".into(), b"1".to_vec()),
        ("secret".into(), b"hidden".to_vec()),
        ("total".into(), b"42".to_vec()),
    ]
    .into();
    assert_eq!(saved.state, serde_json::to_value(expected).unwrap());
    context
        .inbox
        .db
        .execute_unprepared(
            "ALTER TABLE session_states ADD CONSTRAINT reject_rewrite CHECK (false) NOT VALID",
        )
        .await
        .unwrap();
    let third = job(3, "session", 3);
    context.inbox.receive(&third).await.unwrap();
    assert_eq!(context.execute_next().await.unwrap(), Some(third.id));
    assert_eq!(context.execute_next().await.unwrap(), None);
    context.finish().await;
}
