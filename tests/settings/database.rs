use sandbox_worker::settings::{
    database_settings::DatabaseSettings, executor_settings::ExecutorSettings,
    messaging_settings::MessagingSettings,
};

#[test]
fn each_role_requires_only_its_database_and_own_broker() {
    let database = [(
        "WORKER_DATABASE_URL".into(),
        "postgres://localhost/worker".into(),
    )];
    let api = [("DATABASE_URL".into(), "postgres://localhost/api".into())];
    let broker = [
        ("AMQP_URL".into(), "amqp://localhost".into()),
        ("EXECUTION_QUEUE".into(), "commands".into()),
    ];
    let vm = [
        ("VM_AMQP_URL".into(), "amqp://vm".into()),
        ("VM_REQUEST_QUEUE".into(), "requests".into()),
        ("VM_RESULT_QUEUE".into(), "results".into()),
    ];
    let db: DatabaseSettings = envy::from_iter(database.clone()).unwrap();
    let messaging: MessagingSettings =
        envy::from_iter(database.clone().into_iter().chain(broker.clone())).unwrap();
    let executor: ExecutorSettings =
        envy::from_iter(database.clone().into_iter().chain(vm.clone())).unwrap();
    assert_eq!(db.worker_database_url, messaging.worker_database_url);
    assert_eq!(db.worker_database_url, executor.worker_database_url);
    assert!(envy::from_iter::<_, DatabaseSettings>(api.clone()).is_err());
    assert!(
        envy::from_iter::<_, MessagingSettings>(api.clone().into_iter().chain(broker)).is_err()
    );
    assert!(envy::from_iter::<_, ExecutorSettings>(api.into_iter().chain(vm)).is_err());
    assert!(envy::from_iter::<_, MessagingSettings>(database.clone()).is_err());
    assert!(envy::from_iter::<_, ExecutorSettings>(database.clone()).is_err());
    assert!(
        envy::from_iter::<_, DatabaseSettings>(
            database
                .into_iter()
                .chain([("DATABASE_MAX_CONNECTIONS".into(), "0".into())])
        )
        .is_err()
    );
}
