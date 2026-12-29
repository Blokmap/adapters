//! Metrics and span enrichment for database operations
//!
//! Query functions keep their own `#[instrument]` spans, which carry the
//! static attributes of the query. [`observe`] adds what is only known at
//! runtime (duration, outcome, returned rows) and records the
//! `db.client.operation.duration` metric, regardless of whether the span is
//! enabled

use std::fmt::Display;
use std::sync::{LazyLock, OnceLock};
use std::time::Instant;

use diesel::result::{DatabaseErrorKind, Error as DieselError};
use error_type::ErrorType;
use opentelemetry::metrics::Histogram;
use opentelemetry::trace::Status;
use opentelemetry::{KeyValue, global};
use opentelemetry_semantic_conventions::attribute::{
	DB_COLLECTION_NAME,
	DB_NAMESPACE,
	DB_OPERATION_NAME,
	DB_QUERY_SUMMARY,
	DB_RESPONSE_RETURNED_ROWS,
	DB_RESPONSE_STATUS_CODE,
	DB_SYSTEM_NAME,
	ERROR_TYPE,
	SERVER_ADDRESS,
	SERVER_PORT,
};
use opentelemetry_semantic_conventions::metric::{
	DB_CLIENT_CONNECTION_WAIT_TIME,
	DB_CLIENT_OPERATION_DURATION,
};
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::{DbQueryError, DbTarget};

/// Histogram boundaries for database durations, as recommended by the
/// semantic conventions
const DURATION_BUCKETS: [f64; 9] =
	[0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0];

pub(crate) struct DbMetrics {
	/// `db.client.operation.duration`
	pub(crate) operation_duration:   Histogram<f64>,
	/// `db.client.connection.wait_time`
	pub(crate) connection_wait_time: Histogram<f64>,
}

/// The database instruments
///
/// Created on first use, which must come after the global meter provider is
/// set up or they will be no-ops
pub(crate) static DB_METRICS: LazyLock<DbMetrics> = LazyLock::new(|| {
	let meter = global::meter("blokmap.core.metrics.database");

	let operation_duration = meter
		.f64_histogram(DB_CLIENT_OPERATION_DURATION)
		.with_description("Duration of database client operations")
		.with_unit("s")
		.with_boundaries(DURATION_BUCKETS.to_vec())
		.build();

	let connection_wait_time = meter
		.f64_histogram(DB_CLIENT_CONNECTION_WAIT_TIME)
		.with_description("Time it took to obtain a connection from the pool")
		.with_unit("s")
		.with_boundaries(DURATION_BUCKETS.to_vec())
		.build();

	DbMetrics { operation_duration, connection_wait_time }
});

/// The attributes describing the database server, set once by
/// [`DbClient::new`](crate::DbClient::new)
static SERVER_ATTRIBUTES: OnceLock<Vec<KeyValue>> = OnceLock::new();

/// The name of the database, set along with [`SERVER_ATTRIBUTES`]
static NAMESPACE: OnceLock<String> = OnceLock::new();

/// Fallback for [`SERVER_ATTRIBUTES`] when no client was created (eg. tests)
static SYSTEM_ATTRIBUTES: LazyLock<Vec<KeyValue>> =
	LazyLock::new(|| vec![KeyValue::new(DB_SYSTEM_NAME, "postgresql")]);

/// Set the server attributes recorded with every operation
///
/// Only the first call has an effect, the process talks to a single database
pub(crate) fn set_server_attributes(target: &DbTarget) {
	let _ = NAMESPACE.set(target.database.clone());
	let _ = SERVER_ATTRIBUTES.set(vec![
		KeyValue::new(DB_SYSTEM_NAME, "postgresql"),
		KeyValue::new(DB_NAMESPACE, target.database.clone()),
		KeyValue::new(SERVER_ADDRESS, target.host.clone()),
		KeyValue::new(SERVER_PORT, i64::from(target.port)),
	]);
}

/// The `db.namespace` of a query span: the name of the database, [`None`] if
/// no client was created yet
#[inline]
#[must_use]
pub fn db_namespace() -> Option<&'static str> {
	NAMESPACE.get().map(String::as_str)
}

fn server_attributes() -> &'static [KeyValue] {
	SERVER_ATTRIBUTES.get().unwrap_or(&SYSTEM_ATTRIBUTES)
}

/// A database operation, as recorded in the telemetry of a query
///
/// Follows the semantic conventions: the operation is the SQL keyword
/// and the query summary is the operation followed by the tables it touches
/// (eg. `SELECT location`)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DbOp {
	operation:  &'static str,
	/// Only set when the operation touches a single table
	collection: Option<&'static str>,
	/// The tables touched by the operation, space separated
	targets:    &'static str,
}

impl DbOp {
	/// An operation on a single table
	#[inline]
	#[must_use]
	pub const fn new(
		operation: &'static str,
		collection: &'static str,
	) -> Self {
		Self { operation, collection: Some(collection), targets: collection }
	}

	#[inline]
	#[must_use]
	pub const fn select(collection: &'static str) -> Self {
		Self::new("SELECT", collection)
	}

	#[inline]
	#[must_use]
	pub const fn insert(collection: &'static str) -> Self {
		Self::new("INSERT", collection)
	}

	#[inline]
	#[must_use]
	pub const fn update(collection: &'static str) -> Self {
		Self::new("UPDATE", collection)
	}

	#[inline]
	#[must_use]
	pub const fn delete(collection: &'static str) -> Self {
		Self::new("DELETE", collection)
	}

	/// A `SELECT` over multiple tables (eg. a join), `tables` lists them
	/// space separated in the order they appear in the query
	#[inline]
	#[must_use]
	pub const fn select_join(tables: &'static str) -> Self {
		Self { operation: "SELECT", collection: None, targets: tables }
	}

	#[inline]
	#[must_use]
	pub fn operation(&self) -> &'static str { self.operation }

	#[inline]
	#[must_use]
	pub fn collection(&self) -> Option<&'static str> { self.collection }

	/// The `db.query.summary` of this operation, eg. `SELECT location`
	#[inline]
	#[must_use]
	pub fn summary(&self) -> String {
		format!("{} {}", self.operation, self.targets)
	}
}

/// How a database error is reported in telemetry
pub trait DbErrorInfo: Display {
	/// The `error.type` of this error, [`None`] if the operation itself
	/// succeeded (eg. a query that found no rows)
	fn db_error_type(&self) -> Option<&'static str>;

	/// The SQLSTATE of this error, if known
	///
	/// Diesel doesn't expose the code PostgreSQL sends, so this is mapped
	/// from the kinds of error diesel distinguishes. Errors of other kinds
	/// have no code
	fn sqlstate(&self) -> Option<&'static str>;
}

impl DbErrorInfo for DieselError {
	fn db_error_type(&self) -> Option<&'static str> {
		let error_type = match self {
			Self::NotFound => return None,
			Self::DatabaseError(kind, _) => {
				match kind {
					DatabaseErrorKind::UniqueViolation => "unique",
					DatabaseErrorKind::ForeignKeyViolation => "foreign_key",
					DatabaseErrorKind::CheckViolation => "check",
					DatabaseErrorKind::ExclusionViolation => "exclusion",
					DatabaseErrorKind::NotNullViolation => "not_null",
					DatabaseErrorKind::RestrictViolation => "restrict",
					DatabaseErrorKind::SerializationFailure => "serialization",
					DatabaseErrorKind::ReadOnlyTransaction => {
						"read_only_transaction"
					},
					DatabaseErrorKind::ClosedConnection => "closed_connection",
					DatabaseErrorKind::UnableToSendCommand => {
						"unable_to_send_command"
					},
					_ => "database_error",
				}
			},
			Self::DeserializationError(_) => "deserialization",
			Self::SerializationError(_) => "bind_serialization",
			Self::QueryBuilderError(_) => "query_builder",
			Self::InvalidCString(_) => "invalid_c_string",
			Self::RollbackErrorOnCommit { .. } => "rollback_on_commit",
			Self::RollbackTransaction => "rollback_transaction",
			Self::BrokenTransactionManager => "broken_transaction_manager",
			Self::AlreadyInTransaction => "already_in_transaction",
			Self::NotInTransaction => "not_in_transaction",
			_ => "other",
		};

		Some(error_type)
	}

	fn sqlstate(&self) -> Option<&'static str> {
		let Self::DatabaseError(kind, _) = self else {
			return None;
		};

		match kind {
			DatabaseErrorKind::UniqueViolation => Some("23505"),
			DatabaseErrorKind::ForeignKeyViolation => Some("23503"),
			DatabaseErrorKind::NotNullViolation => Some("23502"),
			DatabaseErrorKind::CheckViolation => Some("23514"),
			DatabaseErrorKind::ExclusionViolation => Some("23P01"),
			DatabaseErrorKind::RestrictViolation => Some("23001"),
			DatabaseErrorKind::SerializationFailure => Some("40001"),
			DatabaseErrorKind::ReadOnlyTransaction => Some("25006"),
			_ => None,
		}
	}
}

impl DbErrorInfo for DbQueryError {
	fn db_error_type(&self) -> Option<&'static str> {
		match self {
			Self::NotFound { .. } | Self::PaginationOffsetTooLarge { .. } => {
				None
			},
			Self::Other(e) => e.db_error_type(),
			_ => Some(self.error_type()),
		}
	}

	fn sqlstate(&self) -> Option<&'static str> {
		match self {
			Self::Unique(_) => Some("23505"),
			Self::ForeignKey(_) => Some("23503"),
			Self::Restrict(_) => Some("23001"),
			Self::Check(_) => Some("23514"),
			Self::Exclusion(_) => Some("23P01"),
			Self::NotNull { .. } => Some("23502"),
			Self::Serialization => Some("40001"),
			Self::Other(e) => e.sqlstate(),
			Self::NotFound { .. } | Self::PaginationOffsetTooLarge { .. } => {
				None
			},
		}
	}
}

/// The current span, if it is the span of a database query
///
/// Query spans are recognised by their `db.query.summary` field, which the
/// `db.run` span doesn't have
pub(crate) fn query_span() -> Option<Span> {
	let span = Span::current();
	let is_query = span
		.metadata()
		.is_some_and(|m| m.fields().field(DB_QUERY_SUMMARY).is_some());

	is_query.then_some(span)
}

/// Run a single database operation and record its telemetry
///
/// Records `db.client.operation.duration`. When called inside a query span,
/// also sets `error.type`, the error status and `db.response.status_code`
/// on it if the operation failed
#[inline]
pub fn observe<T, E, F>(op: DbOp, f: F) -> Result<T, E>
where
	E: DbErrorInfo,
	F: FnOnce() -> Result<T, E>,
{
	observe_with(op, f, |_| None)
}

/// Like [`observe`], for operations returning rows: also sets
/// `db.response.returned_rows` on the query span
#[inline]
pub fn observe_rows<T, E, F>(op: DbOp, f: F) -> Result<Vec<T>, E>
where
	E: DbErrorInfo,
	F: FnOnce() -> Result<Vec<T>, E>,
{
	observe_with(op, f, |rows| Some(rows.len()))
}

fn observe_with<T, E, F>(
	op: DbOp,
	f: F,
	returned_rows: impl FnOnce(&T) -> Option<usize>,
) -> Result<T, E>
where
	E: DbErrorInfo,
	F: FnOnce() -> Result<T, E>,
{
	let start = Instant::now();
	let result = f();
	let duration = start.elapsed().as_secs_f64();

	let span = query_span();

	let mut attributes = Vec::with_capacity(9);
	attributes.extend_from_slice(server_attributes());
	attributes.push(KeyValue::new(DB_OPERATION_NAME, op.operation));
	if let Some(collection) = op.collection {
		attributes.push(KeyValue::new(DB_COLLECTION_NAME, collection));
	}
	attributes.push(KeyValue::new(DB_QUERY_SUMMARY, op.summary()));

	match &result {
		Ok(value) => {
			if let (Some(span), Some(rows)) = (&span, returned_rows(value)) {
				let rows = i64::try_from(rows).unwrap_or(i64::MAX);
				span.set_attribute(DB_RESPONSE_RETURNED_ROWS, rows);
			}
		},
		Err(e) => {
			if let Some(code) = e.sqlstate() {
				attributes.push(KeyValue::new(DB_RESPONSE_STATUS_CODE, code));

				if let Some(span) = &span {
					span.set_attribute(DB_RESPONSE_STATUS_CODE, code);
				}
			}

			if let Some(error_type) = e.db_error_type() {
				attributes.push(KeyValue::new(ERROR_TYPE, error_type));

				if let Some(span) = &span {
					span.set_attribute(ERROR_TYPE, error_type);
					span.set_status(Status::error(e.to_string()));
				}
			}
		},
	}

	DB_METRICS.operation_duration.record(duration, &attributes);

	result
}

#[cfg(test)]
mod tests {
	use diesel::result::{DatabaseErrorKind, Error as DieselError};

	use super::{DbErrorInfo, DbOp};
	use crate::DbQueryError;

	fn db_error(kind: DatabaseErrorKind) -> DieselError {
		DieselError::DatabaseError(kind, Box::new(String::from("message")))
	}

	#[test]
	fn summaries_follow_the_conventions() {
		assert_eq!(DbOp::select("location").summary(), "SELECT location");
		assert_eq!(DbOp::insert("tag").summary(), "INSERT tag");
		assert_eq!(DbOp::insert("tag").collection(), Some("tag"));

		let join = DbOp::select_join("location location_institution_link");
		assert_eq!(join.summary(), "SELECT location location_institution_link");
		assert_eq!(join.collection(), None);
	}

	#[test]
	fn not_found_is_not_an_error() {
		assert_eq!(DieselError::NotFound.db_error_type(), None);
		assert_eq!(DieselError::NotFound.sqlstate(), None);

		let e = DbQueryError::NotFound { entity: "location" };
		assert_eq!(e.db_error_type(), None);
		assert_eq!(e.sqlstate(), None);
	}

	#[test]
	fn constraint_violations_map_to_sqlstates() {
		let cases = [
			(DatabaseErrorKind::UniqueViolation, "unique", "23505"),
			(DatabaseErrorKind::ForeignKeyViolation, "foreign_key", "23503"),
			(DatabaseErrorKind::RestrictViolation, "restrict", "23001"),
			(DatabaseErrorKind::NotNullViolation, "not_null", "23502"),
			(DatabaseErrorKind::CheckViolation, "check", "23514"),
			(DatabaseErrorKind::ExclusionViolation, "exclusion", "23P01"),
			(DatabaseErrorKind::SerializationFailure, "serialization", "40001"),
		];

		for (kind, error_type, sqlstate) in cases {
			let diesel = db_error(kind);
			assert_eq!(diesel.db_error_type(), Some(error_type));
			assert_eq!(diesel.sqlstate(), Some(sqlstate));

			// The same after conversion into a `DbQueryError`
			let query = DbQueryError::from(db_error(kind));
			assert_eq!(query.db_error_type(), Some(error_type));
			assert_eq!(query.sqlstate(), Some(sqlstate));
		}
	}

	#[test]
	fn unknown_database_errors_have_no_sqlstate() {
		let e = db_error(DatabaseErrorKind::Unknown);
		assert_eq!(e.db_error_type(), Some("database_error"));
		assert_eq!(e.sqlstate(), None);

		let e =
			DbQueryError::from(db_error(DatabaseErrorKind::ClosedConnection));
		assert_eq!(e.db_error_type(), Some("closed_connection"));
		assert_eq!(e.sqlstate(), None);
	}
}
