pub mod abi;
pub mod api;
pub mod api_sql;
pub mod api_sql2;
pub mod broadcast;
pub mod cursor;
pub mod gafe;
pub mod handler;
pub mod query;
pub mod s256;
pub mod sync;
pub mod user_query;

/// The base sync schema (blocks/txs/logs parents + helpers). Exposed so
/// embedders (muddy-axe) can apply it on fresh databases instead of the
/// manual psql step; every statement is idempotent.
pub const SCHEMA: &str = include_str!("sql/schema.sql");
