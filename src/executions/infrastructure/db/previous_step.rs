use super::model::job::{Column, Entity};
use sea_orm::sea_query::{Expr, ExprTrait, Query, SelectStatement};

pub fn previous_step() -> SelectStatement {
    Query::select()
        .column(Column::StepNumber)
        .from("execution_steps")
        .and_where(Expr::col(Column::SessionId).equals((Entity, Column::SessionId)))
        .and_where(Expr::col(Column::StepNumber).eq(Expr::col((Entity, Column::StepNumber)).sub(1)))
        .to_owned()
}
