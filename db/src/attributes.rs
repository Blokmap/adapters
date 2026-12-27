use otel::build_attr;

/// Number of SQL statements run, on `db.run` spans and HTTP server spans
pub const DB_QUERY_COUNT: &str = build_attr!("db", "query_count");
/// Seconds spent waiting for a pooled database connection
pub const DB_POOL_WAIT_TIME: &str = build_attr!("db", "pool", "wait_time");
/// Seconds spent waiting for a blocking thread to run database operations on
pub const DB_INTERACT_WAIT_TIME: &str =
	build_attr!("db", "interact", "wait_time");
