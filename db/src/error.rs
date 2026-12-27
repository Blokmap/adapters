use deadpool_diesel::{InteractError, PoolError};
use diesel::result::DatabaseErrorKind;
use error_type::ErrorType;
use otel::build_target;
use thiserror::Error;

use crate::Constraint;

const TARGET: &str = build_target!("core", "database", "error");

type DieselError = diesel::result::Error;

pub type DbResult<T, E> = Result<Result<T, E>, DbInteractionError>;
pub type DbQueryResult<T> = Result<T, DbQueryError>;

/// Any possible error when interacting with the database
///
/// Either no operation could be run, or it was and one of its queries failed.
/// An operation itself can only fail with the latter, a [`DbQueryError`]
#[derive(Debug, Error, ErrorType)]
pub enum DbInteractionError {
	#[error(transparent)]
	#[error_type(transparent)]
	Pool(#[from] PoolError),
	#[error("database task panicked")]
	#[error_type = "database_interaction_panicked"]
	Panicked,
	#[error("database task was cancelled")]
	#[error_type = "database_interaction_cancelled"]
	Cancelled,

	#[error(transparent)]
	#[error_type(transparent)]
	QueryError(#[from] DbQueryError),
}

impl DbInteractionError {
	/// Whether a query didn't find what it looked for
	#[inline]
	#[must_use]
	pub const fn is_not_found(&self) -> bool {
		matches!(self, Self::QueryError(DbQueryError::NotFound { .. }))
	}
}

impl From<InteractError> for DbInteractionError {
	fn from(e: InteractError) -> Self {
		match e {
			InteractError::Panic(_) => {
				error!(target: TARGET, "database interaction panicked");

				Self::Panicked
			},
			InteractError::Cancelled => {
				error!(target: TARGET, "database interaction cancelled");

				Self::Cancelled
			},
		}
	}
}

/// Any possible error when executing a database query
#[derive(Debug, Error, ErrorType)]
pub enum DbQueryError {
	/// Invalid pagination offset
	#[error("pagination offset is too large for the amount of data")]
	PaginationOffsetTooLarge { offset: usize, data_len: usize },

	#[error("{entity} not found")]
	NotFound { entity: &'static str },
	/// A row with these values exists already
	#[error("unique constraint `{0}` violated")]
	Unique(Constraint),
	/// A row refers to one that doesn't exist
	#[error("foreign key `{0}` violated")]
	ForeignKey(Constraint),
	/// A row can't be deleted while others refer to it, through a foreign
	/// key with `ON DELETE RESTRICT`
	///
	/// Before version 18, PostgreSQL reported this as a
	/// [`ForeignKey`](Self::ForeignKey) violation
	#[error("restricted by foreign key `{0}`")]
	Restrict(Constraint),
	#[error("check constraint `{0}` violated")]
	Check(Constraint),
	#[error("exclusion constraint `{0}` violated")]
	Exclusion(Constraint),
	/// A column that always needs a value got none
	#[error(
		"missing a value for column `{}` of table `{}`",
		.column.as_deref().unwrap_or("unknown"),
		.table.as_deref().unwrap_or("unknown"),
	)]
	NotNull { table: Option<String>, column: Option<String> },
	#[error("serialization failure, retry the transaction")]
	Serialization,
	#[error(transparent)]
	Other(DieselError),
}

impl From<DieselError> for DbQueryError {
	fn from(e: DieselError) -> Self {
		let (kind, info) = match e {
			DieselError::NotFound => {
				return Self::NotFound { entity: "resource" };
			},
			DieselError::DatabaseError(kind, info) => (kind, info),
			other => return Self::Other(other),
		};

		let constraint = || Constraint::from_info(&*info);

		match kind {
			DatabaseErrorKind::UniqueViolation => Self::Unique(constraint()),
			DatabaseErrorKind::ForeignKeyViolation => {
				Self::ForeignKey(constraint())
			},
			DatabaseErrorKind::RestrictViolation => {
				Self::Restrict(constraint())
			},
			DatabaseErrorKind::CheckViolation => Self::Check(constraint()),
			DatabaseErrorKind::ExclusionViolation => {
				Self::Exclusion(constraint())
			},
			DatabaseErrorKind::NotNullViolation => {
				Self::NotNull {
					table:  info.table_name().map(ToOwned::to_owned),
					column: info.column_name().map(ToOwned::to_owned),
				}
			},
			DatabaseErrorKind::SerializationFailure => Self::Serialization,
			_ => Self::Other(DieselError::DatabaseError(kind, info)),
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn an_interaction_is_not_found_if_its_query_is() {
		let not_found = DbQueryError::NotFound { entity: "location" };
		let other = DbQueryError::Serialization;

		assert!(DbInteractionError::from(not_found).is_not_found());
		assert!(!DbInteractionError::from(other).is_not_found());
		assert!(!DbInteractionError::Cancelled.is_not_found());
	}

	#[test]
	fn violations_name_what_was_violated() {
		let constraint = Constraint::parse("unq__tag__slug");

		assert_eq!(
			DbQueryError::Unique(constraint).to_string(),
			"unique constraint `unq__tag__slug` violated",
		);

		let not_null = DbQueryError::NotNull {
			table:  Some("tag".into()),
			column: Some("slug".into()),
		};
		assert_eq!(
			not_null.to_string(),
			"missing a value for column `slug` of table `tag`",
		);
	}
}
