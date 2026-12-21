use crate::error::Error;
use crate::infrastructure::db::model::result_outbox;
use crate::infrastructure::db::repository::claim_gap::claim_gap;
use crate::infrastructure::db::repository::claim_result::claim_result;
use crate::infrastructure::messaging::rabbitmq::result_publisher::connect_publisher;
use crate::settings::worker_settings::WorkerSettings;
use sea_orm::{ColumnTrait, DatabaseConnection, EntityTrait, QueryFilter};
use std::time::{Duration, Instant};
use tokio::time::sleep;

pub async fn run_outbox(settings: &WorkerSettings, db: &DatabaseConnection) -> Result<(), Error> {
    let publisher = connect_publisher(&settings.amqp_url, &settings.execution_queue).await?;
    let mut scan_at = Instant::now();
    loop {
        if Instant::now() >= scan_at {
            // this is needed for the situations when we have e.g 4 commands:
            // 1. execute step 1, 2. execute step2, 3. execute step3, 4. execute step4
            // step2 was missed, time for step3, but we can't execute step3 because step2 is stuck
            // in this case we need to send message to our api to re-sent the command for step2
            if let Some(blocked) = claim_gap(db).await? {
                eprintln!(
                    "Missing step {} in session {}",
                    blocked.step_number - 1,
                    blocked.session_id
                );
                publisher
                    .publish(
                        "execution.replay.v1",
                        blocked.id,
                        &serde_json::json!({"blocked_execution_id": blocked.id}),
                    )
                    .await?;
            } else {
                scan_at = Instant::now() + Duration::from_secs(5);
            }
        }
        // If everything is ok in our order just notify api that result is ready so we can display it
        let Some(message) = claim_result(db).await? else {
            sleep(Duration::from_millis(200)).await;
            continue;
        };
        publisher
            .publish(
                "execution.result.v1",
                message.execution_id,
                &message.payload,
            )
            .await?;
        // clenaup after ourselves 
        result_outbox::Entity::delete_by_id(message.sequence)
            .filter(result_outbox::Column::AvailableAt.eq(message.available_at))
            .exec(db)
            .await?;
    }
}
