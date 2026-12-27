use std::hash::Hash;
use std::sync::PoisonError;
use std::time::Duration;

use crate::{
	CACHE_COLLECTION_NAME,
	CACHE_OPERATION_NAME,
	CACHE_SYSTEM_NAME,
	CacheConfig,
	ManagedCache,
	TARGET,
	build_cache,
};

#[derive(Clone, Copy, Debug)]
pub struct CacheInfo {
	pub name:      &'static str,
	pub capacity:  u64,
	pub tti:       Option<Duration>,
	pub ttl:       Option<Duration>,
	pub entries:   u64,
	pub occupancy: f32,
}

/// Type erased interface to a cache to allow runtime management
pub trait GenericCache: Send + Sync {
	/// Get the caches name
	fn name(&self) -> &'static str;

	/// Get the current config of the cache
	fn config(&self) -> CacheConfig;

	/// Get the current (approximate) entry count of the backing cache
	fn entry_count(&self) -> u64;

	/// Get information about the cache
	#[inline]
	fn get_info(&self) -> CacheInfo {
		let config = self.config();
		let entries = self.entry_count();

		#[allow(clippy::cast_precision_loss)]
		let occupancy = (entries as f64) / (config.capacity as f64);
		// Round to 2 decimals
		#[allow(clippy::cast_possible_truncation)]
		let occupancy = (occupancy * 100.0).round_ties_even() as f32 / 100.0;

		CacheInfo {
			name: self.name(),
			capacity: config.capacity,
			tti: config.tti,
			ttl: config.ttl,
			entries,
			occupancy,
		}
	}

	/// Replace the backing cache of [`self`] with a new one using the given
	/// config
	///
	/// # Warning
	/// This creates a whole new cache and so will need to be warmed up again
	/// Replace the backing cache by an empty one with the given config
	///
	/// # Panics
	/// Panics if the config is [invalid](CacheConfig::validate)
	fn recreate_with_config(&self, config: CacheConfig);

	/// Flush all entries in [`self`]
	fn flush(&self);
}

impl<K, V> GenericCache for ManagedCache<K, V>
where
	K: Eq + Hash + Send + Sync + 'static,
	V: Clone + Send + Sync + 'static,
{
	#[inline]
	fn name(&self) -> &'static str { self.name }

	#[inline]
	fn config(&self) -> CacheConfig {
		*self.config.read().unwrap_or_else(PoisonError::into_inner)
	}

	#[inline]
	fn entry_count(&self) -> u64 { self.handle().entry_count() }

	#[instrument(
		skip_all,
		level = "info",
		target = TARGET,
		name = "cache.recreate"
		fields(
			otel.kind = "internal",
			{CACHE_SYSTEM_NAME} = "moka",
			{CACHE_COLLECTION_NAME} = self.name,
		),
	)]
	#[inline]
	fn recreate_with_config(&self, config: CacheConfig) {
		let new_cache = build_cache(self.name, config);

		// Loads into the old cache are dropped with it, but their callers may
		// still hand their values out
		self.bump_generation();

		*self.config.write().unwrap_or_else(PoisonError::into_inner) = config;
		*self.cache.write().unwrap_or_else(PoisonError::into_inner) = new_cache;
	}

	#[instrument(
		skip_all,
		level = "info",
		target = TARGET,
		name = "cache.flush"
		fields(
			otel.kind = "internal",
			{CACHE_SYSTEM_NAME} = "moka",
			{CACHE_COLLECTION_NAME} = self.name,
			{CACHE_OPERATION_NAME} = "flush",
		),
	)]
	#[inline]
	fn flush(&self) {
		self.bump_generation();
		self.handle().invalidate_all();
	}
}
