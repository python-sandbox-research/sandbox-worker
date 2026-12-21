use crate::error::Error;
use crate::executions::infrastructure::db::model::result_outbox;
use crate::executions::infrastructure::db::repository::claim_gap::claim_gap;
use crate::executions::infrastructure::db::repository::claim_result::claim_result;
use crate::executions::infrastructure::messaging::dto::replay_request::ReplayRequest;
use crate::executions::infrastructure::messaging::rabbitmq::result_publisher::ResultPublisher;
use crate::shutdown::Shutdown;
use sea_orm::{ColumnTrait, DatabaseConnection, EntityTrait, QueryFilter};
use std::time::{Duration, Instant};
use uuid::Uuid;

pub struct OutboxPoller {
    pub db: DatabaseConnection,
    pub publisher: ResultPublisher,
}

impl OutboxPoller {
    pub async fn request_missing_step(&self) -> Result<bool, Error> {
        let Some(blocked) = claim_gap(&self.db).await? else {
            return Ok(false);
        };
        eprintln!(
            "Missing step {} in session {}",
            blocked.step_number - 1,
            blocked.session_id
        );
        let request = ReplayRequest {
            blocked_execution_id: blocked.id,
        };
        self.publisher
            .publish("execution.replay.v1", blocked.id, &request)
            .await?;
        Ok(true)
    }

    pub async fn publish_next(&self) -> Result<Option<Uuid>, Error> {
        let Some(message) = claim_result(&self.db).await? else {
            return Ok(None);
        };
        self.publisher
            .publish(
                "execution.result.v1",
                message.execution_id,
                &message.payload,
            )
            .await?;
        result_outbox::Entity::delete_by_id(message.sequence)
            .filter(result_outbox::Column::AvailableAt.eq(message.available_at))
            .exec(&self.db)
            .await?;
        Ok(Some(message.execution_id))
    }

    pub async fn run(&self, stop: &mut Shutdown) -> Result<(), Error> {
        let mut scan_at = Instant::now();
        let mut delay = Duration::ZERO;
        while !stop.during(delay).await {
            if Instant::now() >= scan_at && !self.request_missing_step().await? {
                scan_at = Instant::now() + Duration::from_secs(5);
            }
            delay = match self.publish_next().await? {
                Some(_) => Duration::ZERO,
                None => Duration::from_millis(200),
            };
        }
        Ok(())
    }
}
