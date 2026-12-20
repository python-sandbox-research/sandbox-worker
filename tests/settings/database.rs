use sandbox_worker::settings::database_settings::DatabaseSettings;
use sandbox_worker::settings::worker_settings::WorkerSettings;

#[test]
fn worker_and_migrations_require_their_own_database() {
    let environment = [
        ("DATABASE_URL".into(), "postgres://localhost/api".into()),
        ("AMQP_URL".into(), "amqp://localhost".into()),
        ("EXECUTION_QUEUE".into(), "executions.run.v1".into()),
        ("VM_AMQP_URL".into(), "amqp://vm-rabbitmq".into()),
        (
            "VM_REQUEST_QUEUE".into(),
            "vm.execution.requested.v1".into(),
        ),
    ];
    let worker_error = envy::from_iter::<_, WorkerSettings>(environment.clone())
        .err()
        .expect("worker must not use the API database");
    assert_eq!(
        worker_error,
        envy::Error::MissingValue("worker_database_url")
    );
    assert!(envy::from_iter::<_, DatabaseSettings>(environment.clone()).is_err());

    let database = [(
        "WORKER_DATABASE_URL".into(),
        "postgres://localhost/worker".into(),
    )];
    let migrations: DatabaseSettings = envy::from_iter(database.clone()).unwrap();
    let worker: WorkerSettings = envy::from_iter(environment.into_iter().chain(database)).unwrap();
    assert_eq!(worker.worker_database_url, migrations.worker_database_url);
    assert_eq!(worker.worker_database_url, "postgres://localhost/worker");
}
