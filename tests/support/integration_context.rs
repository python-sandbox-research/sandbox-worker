use crate::migrations::migrator::Migrator;
use crate::support::recording_executor::RecordingExecutor;
use lapin::options::{
    BasicPublishOptions, ConfirmSelectOptions, QueueDeclareOptions, QueueDeleteOptions,
};
use lapin::types::{AMQPValue, FieldTable};
use lapin::{BasicProperties, Channel, Confirmation, Connection, ConnectionProperties};
use sandbox_framework::Sandbox;
use sandbox_framework::analysis::{analysis_result::AnalysisResult, code_analyzer::CodeAnalyzer};
use sandbox_framework::execution::execution_job::ExecutionJob;
use sandbox_framework::session::state_controller::StateController;
use sandbox_worker::application::use_cases::execute_next_job::ExecuteNextJob;
use sandbox_worker::error::Error;
use sandbox_worker::infrastructure::db::repository::inbox::Inbox;
use sandbox_worker::infrastructure::messaging::rabbitmq::consumer::RabbitConsumer;
use sandbox_worker::infrastructure::messaging::rabbitmq::consumer::connect_consumer;
use sandbox_worker::jobs::receive::receive;
use sandbox_worker::settings::worker_settings::WorkerSettings;
use sea_orm::{ConnectOptions, ConnectionTrait, Database, DatabaseConnection};
use serde_json::json;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

pub struct IntegrationContext {
    pub inbox: Inbox,
    pub executor: RecordingExecutor,
    pub analysis: AnalysisResult,
    pub connection: Connection,
    pub channel: Channel,
    pub queue: String,
    options: ConnectOptions,
    admin: DatabaseConnection,
    amqp_url: String,
}

impl IntegrationContext {
    pub async fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let queue = format!(
            "worker_test_{}_{}_{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let mut options = ConnectOptions::new(
            std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL required"),
        );
        options.max_connections(5).sqlx_logging(false);
        let admin = Database::connect(options.clone()).await.unwrap();
        admin
            .execute_unprepared(&format!("CREATE SCHEMA {queue}"))
            .await
            .unwrap();
        options.set_schema_search_path(queue.clone());
        let db = Database::connect(options.clone()).await.unwrap();
        Migrator::apply(&db).await.unwrap();
        let amqp_url = std::env::var("TEST_AMQP_URL").expect("TEST_AMQP_URL required");
        let connection = Connection::connect(&amqp_url, ConnectionProperties::default())
            .await
            .unwrap();
        let channel = connection.create_channel().await.unwrap();
        let mut arguments = FieldTable::default();
        arguments.insert(
            "x-queue-type".into(),
            AMQPValue::LongString("quorum".into()),
        );
        channel
            .queue_declare(
                queue.clone().into(),
                QueueDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
                arguments,
            )
            .await
            .unwrap();
        channel
            .confirm_select(ConfirmSelectOptions::default())
            .await
            .unwrap();
        Self {
            inbox: Inbox { db },
            executor: RecordingExecutor::default(),
            analysis: AnalysisResult::default(),
            connection,
            channel,
            queue,
            options,
            admin,
            amqp_url,
        }
    }

    pub async fn execute_next(&self) -> Result<Option<uuid::Uuid>, Error> {
        ExecuteNextJob {
            store: self.inbox.clone(),
            sandbox: Sandbox::new(
                CodeAnalyzer {
                    analysis: self.analysis.clone(),
                },
                StateController,
                &self.executor,
            ),
        }
        .execute()
        .await
    }

    pub async fn make_ready(&self, id: uuid::Uuid) {
        use sandbox_worker::infrastructure::db::model::job;
        use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, sea_query::Expr};
        job::Entity::update_many()
            .filter(job::Column::Id.eq(id))
            .col_expr(job::Column::AvailableAt, Expr::current_timestamp())
            .exec(&self.inbox.db)
            .await
            .unwrap();
    }

    pub async fn reconnect(&self) -> Inbox {
        Inbox {
            db: Database::connect(self.options.clone()).await.unwrap(),
        }
    }

    pub async fn consumer(&self) -> RabbitConsumer {
        connect_consumer(&self.amqp_url, &self.queue).await.unwrap()
    }

    pub async fn receive(&self, consumer: &mut RabbitConsumer) -> Result<(), Error> {
        let delivery =
            tokio::time::timeout(std::time::Duration::from_secs(10), consumer.next()).await??;
        receive(&self.inbox, consumer, delivery).await
    }

    pub fn settings(&self) -> WorkerSettings {
        WorkerSettings {
            worker_database_url: std::env::var("TEST_DATABASE_URL").unwrap(),
            amqp_url: self.amqp_url.clone(),
            execution_queue: self.queue.clone(),
            vm_amqp_url: self.amqp_url.clone(),
            vm_request_queue: format!("{}.vm", self.queue),
        }
    }

    pub fn properties(job: &ExecutionJob) -> BasicProperties {
        BasicProperties::default()
            .with_delivery_mode(2)
            .with_content_type("application/json".into())
            .with_type("execution.run.v2".into())
            .with_message_id(job.id.to_string().into())
            .with_correlation_id(job.session_id.clone().into())
    }

    pub fn payload(job: &ExecutionJob) -> serde_json::Value {
        json!({
            "schema_version": 2,
            "message_id": job.id.to_string(),
            "execution_id": job.id,
            "session_id": job.session_id,
            "step_number": job.step_number,
            "code": job.code.text,
            "language": job.code.language,
            "version": job.code.version,
        })
    }

    pub async fn publish(&self, job: &ExecutionJob) {
        self.publish_raw(
            &serde_json::to_vec(&Self::payload(job)).unwrap(),
            Self::properties(job),
        )
        .await;
    }

    pub async fn publish_raw(&self, bytes: &[u8], properties: BasicProperties) {
        let confirmation = self
            .channel
            .basic_publish(
                "".into(),
                self.queue.clone().into(),
                BasicPublishOptions {
                    mandatory: true,
                    ..Default::default()
                },
                bytes,
                properties,
            )
            .await
            .unwrap()
            .await
            .unwrap();
        assert!(matches!(confirmation, Confirmation::Ack(None)));
    }

    pub async fn finish(self) {
        for queue in [self.queue.clone(), format!("{}.invalid", self.queue)] {
            self.channel
                .queue_delete(queue.into(), QueueDeleteOptions::default())
                .await
                .unwrap();
        }
        self.connection
            .close(200, "test finished".into())
            .await
            .unwrap();
        self.inbox.db.close().await.unwrap();
        self.admin
            .execute_unprepared(&format!("DROP SCHEMA {} CASCADE", self.queue))
            .await
            .unwrap();
        self.admin.close().await.unwrap();
    }
}
