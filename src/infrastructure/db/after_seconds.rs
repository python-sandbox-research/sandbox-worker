use sea_orm::sea_query::{Expr, ExprTrait, Func};

pub fn after_seconds(seconds: i32) -> Expr {
    Func::cust("clock_timestamp")
        .add(Expr::val(seconds).mul(Expr::val("1 second").cast_as("interval")))
}
