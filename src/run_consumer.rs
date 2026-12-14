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
                if let Err(error) = consumer.run(inbox).await {
                    eprintln!("Consumer disconnected, will retry: {error}");
                }
            }
            Err(error) => eprintln!("RabbitMQ consumer unavailable, will retry: {error}"),
        }
        sleep(Duration::from_secs(1)).await;
    }
}
