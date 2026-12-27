use std::any::{Any, TypeId};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::{
	ArcValue,
	CacheConfig,
	CacheKey,
	GenericCache,
	ManagedCache,
	Source,
};

/// A registry of caches, at most one per [`CacheKey`] type
///
/// Each cache holds the values of a key type as loaded from a [`Source`], the
/// source also names the cache. Methods take the source type `S` to know the
/// value type of a cache.
///
/// Keys without a registered cache are always loaded from the source by
/// [`CachingProvider`](crate::CachingProvider), which is the right choice for
/// per-user or high-churn data
///
/// # Invalidation
/// Every write must invalidate all cached values that embed the written data.
/// Writes made outside of this process can't invalidate anything, the
/// time-to-live of each cache acts as a safety net for those
#[derive(Default)]
pub struct Caches {
	/// The caches by key type, values are `ManagedCache<K, ArcValue<S, K>>`
	typed:   HashMap<TypeId, Arc<dyn Any + Send + Sync>>,
	/// The same caches by name, for runtime management
	by_name: BTreeMap<&'static str, Arc<dyn GenericCache>>,
}

impl Caches {
	/// Register a cache for the values of a [`CacheKey`] as loaded by the
	/// [`Source`] `S`
	///
	/// # Panics
	/// Panics if a cache for the same key type, or with the same
	/// [name](Source::NAME), was already registered
	#[must_use]
	pub fn register<K, S>(mut self, config: CacheConfig) -> Self
	where
		K: CacheKey,
		S: Source<K>,
	{
		let cache =
			Arc::new(ManagedCache::<K, ArcValue<S, K>>::new(S::NAME, config));

		let previous = self.by_name.insert(S::NAME, cache.clone());
		assert!(
			previous.is_none(),
			"a cache named `{}` was already registered",
			S::NAME,
		);

		let previous = self.typed.insert(TypeId::of::<K>(), cache);
		assert!(
			previous.is_none(),
			"a cache for the key type of `{}` was already registered",
			S::NAME,
		);

		self
	}

	/// Get the managed cache for a [`CacheKey`], [`None`] if there is none
	///
	/// # Panics
	/// Panics if it was registered for a source with a different value type:
	/// it would never be used
	#[inline]
	pub(crate) fn managed<K, S>(
		&self,
	) -> Option<&ManagedCache<K, ArcValue<S, K>>>
	where
		K: CacheKey,
		S: Source<K>,
	{
		let cache = self.typed.get(&TypeId::of::<K>())?;
		let managed = cache.downcast_ref().unwrap_or_else(|| {
			panic!(
				"the cache of the key type of `{}` was registered for another \
				 value type",
				S::NAME,
			)
		});

		Some(managed)
	}

	/// Get a cache by its name for runtime management
	#[inline]
	#[must_use]
	pub fn get_generic(&self, name: &str) -> Option<&dyn GenericCache> {
		self.by_name.get(name).map(AsRef::as_ref)
	}

	/// Iterate over all caches for runtime management
	#[inline]
	pub fn iter_generic(&self) -> impl Iterator<Item = &dyn GenericCache> {
		self.by_name.values().map(AsRef::as_ref)
	}

	/// Invalidate a single cached value
	#[inline]
	pub async fn invalidate<K, S>(&self, key: &K)
	where
		K: CacheKey,
		S: Source<K>,
	{
		if let Some(cache) = self.managed::<K, S>() {
			cache.invalidate(key).await;
		}
	}

	/// Invalidate all cached values of a key type
	#[inline]
	pub fn invalidate_all<K, S>(&self)
	where
		K: CacheKey,
		S: Source<K>,
	{
		if let Some(cache) = self.managed::<K, S>() {
			cache.flush();
		}
	}

	/// Invalidate all cached values of a key type that match a predicate
	#[inline]
	pub fn invalidate_if<K, S, F>(&self, predicate: F)
	where
		K: CacheKey,
		S: Source<K>,
		F: Fn(&K, &ArcValue<S, K>) -> bool + Send + Sync + 'static,
	{
		if let Some(cache) = self.managed::<K, S>() {
			cache.invalidate_if(predicate);
		}
	}
}
