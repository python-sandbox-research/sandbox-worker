use sandbox_worker::infrastructure::db::repository::inbox::Inbox;
use sandbox_worker::infrastructure::messaging::rabbitmq::consumer::RabbitConsumer;
use sandbox_worker::settings::worker_settings::WorkerSettings;
use std::time::Duration;
use tokio::time::sleep;

pub async fn run_consumer(settings: &WorkerSettings, inbox: &Inbox) {
    let queue = &settings.execution_queue;
    loop {
        match RabbitConsumer::connect(&settings.amqp_url, queue).await {
            Ok(consumer) => {
                println!("Consuming execution commands from {queue}");
                let publisher = consumer.result_publisher(queue);
                let result = tokio::select! {
                    result = consumer.run(inbox) => result,
                    result = publisher.run(&inbox.db) => result,
                };
                if let Err(error) = result {
                    eprintln!("Worker messaging disconnected, will retry: {error}");
                }
            }
            Err(error) => eprintln!("RabbitMQ consumer unavailable, will retry: {error}"),
        }
        sleep(Duration::from_secs(1)).await;
    }
}
