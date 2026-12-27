use std::collections::HashMap;
use std::sync::Arc;

use error_type::ErrorType;

use crate::CacheKey;

/// The result of [`Source::load_many`]
pub type LoadResult<K, S> =
	Result<HashMap<K, <S as Source<K>>::Value>, <S as Source<K>>::Error>;

/// Somewhere values for a [`CacheKey`] can be loaded from: a database, an
/// HTTP API, …
pub trait Source<K: CacheKey>: Sync {
	/// The unique name of the values for this key, used in telemetry, errors
	/// and cache management
	const NAME: &'static str;

	/// The value identified by a key
	///
	/// Providers wrap this in an [`Arc`], so implementors should use the
	/// plain value
	type Value: Send + Sync + 'static;

	/// The error returned when loading fails
	type Error: std::error::Error + ErrorType + Send + Sync + 'static;

	/// Load the values for a batch of (deduplicated, non-empty) keys
	///
	/// # Contract
	/// - Only entries for requested keys may be returned
	/// - Keys that identify a single entity (eg. an ID) omit the entry if the
	///   entity doesn't exist, this results in a not found error that isn't
	///   cached
	/// - Keys that identify a relation (eg. the tags of a location) return an
	///   entry for **every** key, empty if there is nothing related, so that
	///   empty relations get cached as well (see
	///   [`group_for_keys`](crate::group_for_keys))
	/// - A value must never depend on who is asking for it (eg. the current
	///   user), since cached values are shared between all callers
	fn load_many(
		&self,
		keys: Arc<[K]>,
	) -> impl Future<Output = LoadResult<K, Self>> + Send;
}
