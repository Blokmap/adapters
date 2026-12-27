use std::hash::Hash;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{PoisonError, RwLock};
use std::time::Duration;

use moka::future::Cache;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use utoipa::ToSchema;

use crate::metrics::{self, CacheRecorder};
use crate::{
	CACHE_COLLECTION_NAME,
	CACHE_OPERATION_NAME,
	CACHE_SYSTEM_NAME,
	TARGET,
};

/// Configuration settings of a cache
#[derive(Clone, Copy, Debug, Deserialize, Serialize, ToSchema)]
pub struct CacheConfig {
	/// The maximum amount of entries in the backing cache
	pub capacity: u64,
	/// How long an entry may go unread before it expires
	#[schema(value_type = Option<String>)]
	pub tti:      Option<Duration>,
	/// How long an entry may live at most, regardless of how often it is
	/// read
	///
	/// Acts as a safety net for writes the cache can't be told about (eg.
	/// other processes)
	#[schema(value_type = Option<String>)]
	pub ttl:      Option<Duration>,
}

/// The longest time-to-idle or time-to-live moka accepts
const MAX_EXPIRY: Duration = Duration::from_hours(1_000 * 365 * 24);

/// Why a [`CacheConfig`] can't be used
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq, Serialize)]
pub enum InvalidCacheConfig {
	#[error("a cache needs a capacity of at least 1")]
	NoCapacity,
	#[error("expiry times can be at most 1000 years")]
	ExpiryTooLong,
}

impl CacheConfig {
	/// Check that a cache can be built with these settings
	///
	/// # Errors
	/// See [`InvalidCacheConfig`]
	#[inline]
	pub fn validate(&self) -> Result<(), InvalidCacheConfig> {
		if self.capacity == 0 {
			return Err(InvalidCacheConfig::NoCapacity);
		}

		let expiries = [self.tti, self.ttl];
		if expiries.into_iter().flatten().any(|expiry| expiry > MAX_EXPIRY) {
			return Err(InvalidCacheConfig::ExpiryTooLong);
		}

		Ok(())
	}
}

/// A cached value, with the generation of its cache when its load started
///
/// Every invalidation bumps the generation of its cache first. A load that
/// started before an invalidation may have read what the invalidating write
/// replaced: comparing generations tells whether a value can predate one
#[derive(Clone, Debug)]
pub struct CacheValue<V> {
	pub value:      V,
	pub generation: u64,
}

impl<V> CacheValue<V> {
	#[inline]
	#[must_use]
	pub fn new(value: V, generation: u64) -> Self { Self { value, generation } }
}

/// A moka cache that can be reconfigured at runtime
///
/// The backing cache lives behind a lock so it can be swapped out by
/// [`GenericCache::recreate_with_config`], callers should grab a
/// [`handle`](Self::handle) and work with that instead of holding the lock
pub struct ManagedCache<K, V> {
	/// The name of the cache for telemetry
	pub(crate) name:   &'static str,
	/// The current config settings
	pub(crate) config: RwLock<CacheConfig>,
	/// The backing moka cache
	pub(crate) cache:  RwLock<Cache<K, CacheValue<V>>>,
	/// Bumped by every invalidation, see [`Loaded`]
	generation:        AtomicU64,
	/// Records the metrics of this cache
	recorder:          CacheRecorder,
}

impl<K, V> ManagedCache<K, V>
where
	K: Eq + Hash + Send + Sync + 'static,
	V: Clone + Send + Sync + 'static,
{
	/// Create a new managed cache
	#[instrument(
		skip_all,
		level = "info",
		target = TARGET,
		name = "cache.new"
		fields(
			otel.kind = "internal",
			{CACHE_SYSTEM_NAME} = "moka",
			{CACHE_COLLECTION_NAME} = name,
		),
	)]
	/// # Panics
	/// Panics if the config is [invalid](CacheConfig::validate)
	#[inline]
	#[must_use]
	pub fn new(name: &'static str, config: CacheConfig) -> Self {
		if let Err(e) = config.validate() {
			panic!("invalid config for cache `{name}`: {e}");
		}

		let cache = build_cache(name, config);

		Self {
			name,
			config: RwLock::new(config),
			cache: RwLock::new(cache),
			generation: AtomicU64::new(0),
			recorder: CacheRecorder::new(name),
		}
	}

	/// The metrics recorder of this cache
	#[inline]
	pub(crate) fn recorder(&self) -> &CacheRecorder { &self.recorder }

	/// Get a handle to the current backing cache
	///
	/// This is a cheap reference count bump
	#[inline]
	#[must_use]
	pub fn handle(&self) -> Cache<K, CacheValue<V>> {
		self.cache.read().unwrap_or_else(PoisonError::into_inner).clone()
	}

	/// The current generation, see [`Loaded`]
	#[inline]
	#[must_use]
	pub fn generation(&self) -> u64 { self.generation.load(Ordering::SeqCst) }

	/// Start an invalidation: before the backing cache drops anything, so a
	/// load racing it sees that it happened
	#[inline]
	pub(crate) fn bump_generation(&self) {
		self.generation.fetch_add(1, Ordering::SeqCst);
	}

	/// Invalidate a specific entry
	#[instrument(
		skip_all,
		level = "info",
		target = TARGET,
		name = "cache.invalidate"
		fields(
			otel.kind = "internal",
			{CACHE_SYSTEM_NAME} = "moka",
			{CACHE_COLLECTION_NAME} = self.name,
			{CACHE_OPERATION_NAME} = "remove",
		),
	)]
	#[inline]
	pub async fn invalidate(&self, key: &K) {
		self.bump_generation();
		self.handle().invalidate(key).await;
	}

	/// Invalidate all entries matching a predicate
	///
	/// Matching entries are removed lazily, but will never be returned again
	#[instrument(
		skip_all,
		level = "info",
		target = TARGET,
		name = "cache.invalidate_if"
		fields(
			otel.kind = "internal",
			{CACHE_SYSTEM_NAME} = "moka",
			{CACHE_COLLECTION_NAME} = self.name,
			{CACHE_OPERATION_NAME} = "remove",
		),
	)]
	#[inline]
	pub fn invalidate_if<F>(&self, predicate: F)
	where
		F: Fn(&K, &V) -> bool + Send + Sync + 'static,
	{
		self.bump_generation();

		// Only fails if invalidation closures aren't enabled, which they
		// always are in `build_cache`
		let predicate = move |key: &K, loaded: &CacheValue<V>| {
			predicate(key, &loaded.value)
		};
		if let Err(e) = self.handle().invalidate_entries_if(predicate) {
			error!(target: TARGET, "failed to register invalidation predicate: {e:?}");
		}
	}
}

/// Build a new moka cache from a [`CacheConfig`]
#[inline]
pub(crate) fn build_cache<K, V>(
	name: &'static str,
	config: CacheConfig,
) -> Cache<K, CacheValue<V>>
where
	K: Eq + Hash + Send + Sync + 'static,
	V: Clone + Send + Sync + 'static,
{
	let mut builder = Cache::builder()
		.name(name)
		.max_capacity(config.capacity)
		.support_invalidation_closures()
		.eviction_listener(move |_key, _value, cause| {
			metrics::record_eviction(name, cause);
		});

	if let Some(tti) = config.tti {
		builder = builder.time_to_idle(tti);
	}

	if let Some(ttl) = config.ttl {
		builder = builder.time_to_live(ttl);
	}

	builder.build()
}

#[cfg(test)]
mod tests {
	use super::*;

	fn config(capacity: u64, ttl: Option<Duration>) -> CacheConfig {
		CacheConfig { capacity, tti: None, ttl }
	}

	#[test]
	fn configs_must_be_buildable() {
		let day = Duration::from_hours(24);

		assert_eq!(config(1, Some(day)).validate(), Ok(()));
		assert_eq!(config(1, Some(MAX_EXPIRY)).validate(), Ok(()));
		assert_eq!(
			config(0, None).validate(),
			Err(InvalidCacheConfig::NoCapacity)
		);
		assert_eq!(
			config(1, Some(MAX_EXPIRY + day)).validate(),
			Err(InvalidCacheConfig::ExpiryTooLong)
		);

		let idle = CacheConfig { tti: Some(Duration::MAX), ..config(1, None) };
		assert_eq!(idle.validate(), Err(InvalidCacheConfig::ExpiryTooLong));
	}
}
