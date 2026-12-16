//! SQL frontend for Quark: parses SQL `SELECT` queries via `sqlparser` and lowers
//! them into validated [`quark_plan::LogicalPlan`]s, with Parquet footer schema
//! auto-inference and end-to-end cluster execution via [`SqlSession`].

mod catalog;
mod error;
mod expr;
mod parquet_schema;
mod planner;
mod session;

pub use catalog::{Catalog, TableSource, normalize_remote_path};
pub use error::{Result, SqlError};
pub use parquet_schema::{
    infer_parquet_schema, quark_schema_from_arrow, quark_schema_from_parquet_metadata,
};
pub use planner::{PlannedQuery, extract_table_names, plan_sql, plan_sql_all};
pub use session::{PreparedStatement, SqlQueryResult, SqlSession, SqlStatementResult};
