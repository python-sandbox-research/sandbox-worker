use crate::migrations::initial::Migration;
use sea_orm::sea_query::{Alias, Func, Query};
use sea_orm::{ConnectionTrait, DatabaseConnection, TransactionTrait};
use sea_orm_migration::prelude::*;

pub struct Migrator;

pub async fn apply_migrations(db: &DatabaseConnection) -> Result<(), DbErr> {
    let tx = db.begin().await?;
    tx.query_one(
        &Query::select()
            .expr(Func::cust(Alias::new("pg_advisory_xact_lock")).arg(76315002))
            .to_owned(),
    )
    .await?;
    Migrator::up(&tx, None).await?;
    tx.commit().await
}

#[async_trait::async_trait]
impl MigratorTrait for Migrator {
    fn migrations() -> Vec<Box<dyn MigrationTrait>> {
        vec![
            Box::new(Migration),
            Box::new(crate::migrations::session_state::Migration),
            Box::new(crate::migrations::execution_uuid::Migration),
            Box::new(crate::migrations::inbox_status::Migration),
            Box::new(crate::migrations::result_outbox::Migration),
            Box::new(crate::migrations::session_permissions::Migration),
            Box::new(crate::migrations::inbox_retries::Migration),
            Box::new(crate::migrations::delivery_leases::Migration),
            Box::new(crate::migrations::inbox_retention::Migration),
            Box::new(crate::migrations::vm_result_inbox::Migration),
        ]
    }
}
