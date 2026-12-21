use crate::executions::infrastructure::db::model::{job, job_status::JobStatus, vm_result_inbox};
use sea_orm::sea_query::{Expr, OnConflict};
use sea_orm::{
    ColumnTrait, DatabaseConnection, DbErr, EntityTrait, QueryFilter, QuerySelect, Set,
    TransactionTrait,
};
use uuid::Uuid;

pub struct VmResultRepository {
    pub db: DatabaseConnection,
}

impl VmResultRepository {
    pub async fn register(&self, id: Uuid) -> Result<Option<Vec<u8>>, DbErr> {
        let inserted = vm_result_inbox::Entity::insert(vm_result_inbox::ActiveModel {
            execution_id: Set(id),
            payload: Set(None),
        })
        .on_conflict(OnConflict::new().do_nothing().to_owned())
        .exec_without_returning(&self.db)
        .await?;
        if inserted == 1 {
            return Ok(None);
        }
        Ok(vm_result_inbox::Entity::find_by_id(id)
            .one(&self.db)
            .await?
            .and_then(|row| row.payload))
    }

    pub async fn receive(&self, id: Uuid, payload: &[u8]) -> Result<bool, DbErr> {
        let tx = self.db.begin().await?;
        let Some(row) = vm_result_inbox::Entity::find_by_id(id)
            .lock_exclusive()
            .one(&tx)
            .await?
        else {
            return Ok(false);
        };
        if let Some(saved) = row.payload {
            return Ok(saved == payload);
        }
        let updated = job::Entity::update_many()
            .filter(job::Column::Id.eq(id))
            .filter(job::Column::Status.eq(JobStatus::Pending))
            .col_expr(job::Column::AvailableAt, Expr::current_timestamp())
            .exec(&tx)
            .await?;
        if updated.rows_affected != 1 {
            return Ok(false);
        }
        vm_result_inbox::Entity::update_many()
            .filter(vm_result_inbox::Column::ExecutionId.eq(id))
            .col_expr(
                vm_result_inbox::Column::Payload,
                Expr::value(payload.to_vec()),
            )
            .exec(&tx)
            .await?;
        tx.commit().await?;
        Ok(true)
    }
}
