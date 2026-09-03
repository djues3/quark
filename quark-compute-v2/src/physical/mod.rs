use crate::{Result, physical_expr::PhysicalExpr};
use arrow::datatypes::SchemaRef;

pub fn lower_physical_expr(expr: quark_plan::Expr, schema: SchemaRef) -> Result<PhysicalExpr> {
    println!("Attempting to lower physical expr: {expr:?} with schema: {schema:?}"); // use the args so the compiler doesn't complain
    todo!()
}
