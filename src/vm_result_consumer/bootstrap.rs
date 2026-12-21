use sandbox_worker::error::Error;
use sandbox_worker::executions::infrastructure::db::connect::connect;
use sandbox_worker::executions::infrastructure::db::repository::vm_result_repository::VmResultRepository;
use sandbox_worker::executions::infrastructure::messaging::rabbitmq::vm_result_consumer::connect_vm_results;
use sandbox_worker::retry::retry;
use sandbox_worker::settings::executor_settings::ExecutorSettings;

pub async fn bootstrap(settings: ExecutorSettings) -> Result<(), Error> {
    settings.validate()?;
    let results = VmResultRepository {
        db: connect(
            &settings.worker_database_url,
            settings.database_max_connections,
        )
        .await?,
    };
    retry(async |stop| {
        connect_vm_results(&settings.vm_amqp_url, &settings.vm_result_queue)
            .await?
            .run(&results, stop)
            .await
    })
    .await
}
