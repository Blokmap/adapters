use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use error_type::ErrorType;
use futures::FutureExt;
use futures::future::join_all;
use moka::Entry;
use moka::future::Cache;
use otel::build_target;
use tracing::field::Empty;
use tracing::{Instrument, Span};

use crate::metrics::CacheRecorder;
use crate::{
	CACHE_COALESCED_COUNT,
	CACHE_COLLECTION_NAME,
	CACHE_HIT,
	CACHE_HITS_COUNT,
	CACHE_KEY,
	CACHE_KEYS_COUNT,
	CACHE_MISSES_COUNT,
	CACHE_OPERATION_NAME,
	CACHE_OUTCOME,
	CACHE_SYSTEM_NAME,
	CacheKey,
	CacheOutcome,
	CacheValue,
	Caches,
	ManagedCache,
	ProviderError,
	Source,
};

const TARGET: &str = build_target!("core", "cache", "provider");

/// The value type of the [`Source`] `S` for keys `K`
pub type SourceValue<S, K> = <S as Source<K>>::Value;

/// The error type of the [`Source`] `S` for keys `K`
pub type SourceError<S, K> = <S as Source<K>>::Error;

/// A shared, cheaply clonable value as handed out by a [`Provider`]
pub type ArcValue<S, K> = Arc<SourceValue<S, K>>;

/// A map of values as handed out by a [`Provider`]
pub type ValueMap<S, K> = HashMap<K, ArcValue<S, K>>;

pub type ProviderResult<K, S> =
	Result<ArcValue<S, K>, ProviderError<SourceError<S, K>>>;
pub type ProviderMapResult<K, S> =
	Result<ValueMap<S, K>, ProviderError<SourceError<S, K>>>;

/// Build the not found error of the [`Source`] `S` for keys `K`
#[inline]
fn not_found<K, S>() -> ProviderError<SourceError<S, K>>
where
	K: CacheKey,
	S: Source<K>,
{
	ProviderError::not_found(S::NAME)
}

/// Hands out values for [`CacheKey`]s loaded from a [`Source`]
pub trait Provider: Sync {
	/// The source values are loaded from
	type Source;

	/// Get a single value
	fn get<K: CacheKey>(
		&self,
		key: K,
	) -> impl Future<Output = ProviderResult<K, Self::Source>> + Send
	where
		Self::Source: Source<K>;

	/// Get many values in one go
	///
	/// Keys that don't exist are absent from the returned map
	fn get_many<K: CacheKey>(
		&self,
		keys: &[K],
	) -> impl Future<Output = ProviderMapResult<K, Self::Source>> + Send
	where
		Self::Source: Source<K>;
}

/// Load a single value from a source
#[inline]
async fn load_one<K, S>(key: K, source: &S) -> ProviderResult<K, S>
where
	K: CacheKey,
	S: Source<K>,
{
	source
		.load_many(Arc::from([key]))
		.await
		.map_err(ProviderError::Source)?
		.remove(&key)
		.map(Arc::new)
		.ok_or_else(not_found::<K, S>)
}

/// Load a batch of deduplicated values from a source
#[inline]
async fn load_batch<K, S>(
	keys: Arc<[K]>,
	source: &S,
) -> Result<HashMap<K, SourceValue<S, K>>, ProviderError<SourceError<S, K>>>
where
	K: CacheKey,
	S: Source<K>,
{
	if keys.is_empty() {
		return Ok(HashMap::new());
	}

	source.load_many(keys).await.map_err(ProviderError::Source)
}

/// Deduplicate a list of [`CacheKey`]s
#[inline]
#[must_use]
pub fn dedup<K: CacheKey>(keys: &[K]) -> Vec<K> {
	let mut keys = keys.to_vec();
	keys.sort_unstable();
	keys.dedup();

	keys
}

/// Group `(parent, value)` pairs under the relation key of their parent
///
/// Every key gets an entry, empty if it has no values, as required by
/// [`Source::load_many`]
#[inline]
pub fn group_for_keys<K, P, V>(
	keys: impl IntoIterator<Item = K>,
	rows: Vec<(P, V)>,
	to_key: impl Fn(P) -> K,
) -> HashMap<K, Vec<V>>
where
	K: Eq + Hash,
{
	let mut map: HashMap<K, Vec<V>> =
		keys.into_iter().map(|k| (k, Vec::new())).collect();

	for (parent, row) in rows {
		if let Some(list) = map.get_mut(&to_key(parent)) {
			list.push(row);
		}
	}

	map
}

/// Get a relation value for each of the given parents, but only if it was
/// actually requested
#[inline]
pub async fn get_relation<P, I, K>(
	provider: &P,
	include: bool,
	parents: &[I],
	to_key: impl Fn(I) -> K,
) -> ProviderMapResult<K, P::Source>
where
	P: Provider,
	P::Source: Source<K>,
	I: Copy,
	K: CacheKey,
{
	if !include || parents.is_empty() {
		return Ok(HashMap::new());
	}

	let keys = parents.iter().map(|&p| to_key(p)).collect::<Vec<_>>();
	provider.get_many(&keys).await
}

/// A [`Provider`] that always loads from its [`Source`]
///
/// To be used in tests or workers that always need fresh data
#[derive(Clone, Copy, Debug)]
pub struct FreshProvider<S> {
	source: S,
}

impl<S> FreshProvider<S> {
	#[inline]
	#[must_use]
	pub fn new(source: S) -> Self { Self { source } }

	/// The source values are loaded from
	#[inline]
	#[must_use]
	pub fn source(&self) -> &S { &self.source }
}

impl<S: Sync> Provider for FreshProvider<S> {
	type Source = S;

	#[inline]
	fn get<K: CacheKey>(
		&self,
		key: K,
	) -> impl Future<Output = ProviderResult<K, S>> + Send
	where
		S: Source<K>,
	{
		load_one(key, &self.source)
	}

	#[inline]
	fn get_many<K: CacheKey>(
		&self,
		keys: &[K],
	) -> impl Future<Output = ProviderMapResult<K, S>> + Send
	where
		S: Source<K>,
	{
		let keys: Arc<[K]> = dedup(keys).into();

		async move {
			let batch = load_batch(keys, &self.source).await?;

			Ok(batch.into_iter().map(|(k, v)| (k, Arc::new(v))).collect())
		}
	}
}

/// A [`Provider`] that tries to get values from a cache, falling back to its
/// [`Source`] on a miss
///
/// Keys without a registered cache are always loaded from the source
///
/// Owns a handle to the [`Caches`] rather than borrowing them: futures of
/// generic loaders that hold a provider with a lifetime can fail to be proven
/// [`Send`] (a higher-ranked lifetime error in axum handlers)
#[derive(Clone)]
pub struct CachingProvider<S> {
	source: S,
	caches: Arc<Caches>,
}

impl<S> CachingProvider<S> {
	#[inline]
	#[must_use]
	pub fn new(source: S, caches: Arc<Caches>) -> Self {
		Self { source, caches }
	}

	/// The source values are loaded from on a miss
	#[inline]
	#[must_use]
	pub fn source(&self) -> &S { &self.source }
}

impl<S: Sync> Provider for CachingProvider<S> {
	type Source = S;

	fn get<K: CacheKey>(
		&self,
		key: K,
	) -> impl Future<Output = ProviderResult<K, S>> + Send
	where
		S: Source<K>,
	{
		let span = debug_span!(
			target: TARGET,
			"cache.get",
			otel.kind = "internal",
			{CACHE_SYSTEM_NAME} = "moka",
			{CACHE_COLLECTION_NAME} = S::NAME,
			{CACHE_OPERATION_NAME} = "get",
			{CACHE_KEY} = ?key,
			{CACHE_HIT} = Empty,
			{CACHE_OUTCOME} = Empty,
		);

		async move {
			let Some(managed) = self.caches.managed::<K, S>() else {
				return load_one(key, &self.source).await;
			};

			let cache = managed.handle();
			let recorder = managed.recorder();
			// Values loaded before an invalidation from here on are stale for
			// this lookup
			let started = managed.generation();

			let outcome = match cache.get(&key).await {
				Some(loaded) => Ok((loaded.value, CacheOutcome::Hit)),
				None => {
					load_missed(&self.source, managed, &cache, key, started)
						.await
				},
			};

			// A failed load still was a miss
			let outcome_kind =
				outcome.as_ref().map_or(CacheOutcome::Miss, |(_, o)| *o);
			recorder.record_lookups(outcome_kind, 1);

			let span = Span::current();
			span.record(CACHE_HIT, outcome_kind == CacheOutcome::Hit);
			span.record(CACHE_OUTCOME, outcome_kind.as_str());

			outcome.map(|(value, _)| value)
		}
		.instrument(span)
	}

	fn get_many<K: CacheKey>(
		&self,
		keys: &[K],
	) -> impl Future<Output = ProviderMapResult<K, S>> + Send
	where
		S: Source<K>,
	{
		let span = debug_span!(
			target: TARGET,
			"cache.get_many",
			otel.kind = "internal",
			{CACHE_SYSTEM_NAME} = "moka",
			{CACHE_COLLECTION_NAME} = S::NAME,
			{CACHE_OPERATION_NAME} = "get",
			{CACHE_KEYS_COUNT} = keys.len(),
			{CACHE_HITS_COUNT} = Empty,
			{CACHE_MISSES_COUNT} = Empty,
			{CACHE_COALESCED_COUNT} = Empty,
		);

		async move {
			let Some(managed) = self.caches.managed::<K, S>() else {
				let keys: Arc<[K]> = dedup(keys).into();
				let batch = load_batch(keys, &self.source).await?;

				return Ok(batch
					.into_iter()
					.map(|(k, v)| (k, Arc::new(v)))
					.collect());
			};

			let cache = managed.handle();
			let recorder = managed.recorder();

			let (mut found, missed_keys) =
				split_hits(&cache, dedup(keys)).await;

			recorder.record_lookups(CacheOutcome::Hit, found.len());

			let current_span = Span::current();
			current_span.record(CACHE_HITS_COUNT, found.len());

			if missed_keys.is_empty() {
				current_span.record(CACHE_MISSES_COUNT, 0);
				current_span.record(CACHE_COALESCED_COUNT, 0);

				return Ok(found);
			}

			let started = managed.generation();
			let results = load_missed_many(
				&self.source,
				managed,
				&cache,
				missed_keys.into(),
				started,
			)
			.await;

			let mut n_missed = 0usize;
			let mut n_coalesced = 0usize;
			let mut stale = vec![];
			let mut error = None;

			for (key, result) in results {
				match result {
					Ok(Settled::Ready(value, outcome)) => {
						if outcome == CacheOutcome::Miss {
							n_missed += 1;
						} else {
							n_coalesced += 1;
						}

						found.insert(key, value);
					},
					Ok(Settled::Stale) => stale.push(key),
					// Keys that don't exist are simply left out
					Err(e) => {
						n_missed += 1;

						if !e.is_not_found() {
							error.get_or_insert(e);
						}
					},
				}
			}

			// Loaded again in a batch of their own, uncached
			let n_stale = stale.len();
			if error.is_none() && !stale.is_empty() {
				let reload = load_batch(stale.into(), &self.source);

				match timed(recorder, reload).await {
					Ok(rows) => {
						found.extend(
							rows.into_iter().map(|(k, v)| (k, Arc::new(v))),
						);
					},
					Err(e) => error = Some(Arc::new(e)),
				}
			}

			recorder.record_lookups(CacheOutcome::Miss, n_missed);
			recorder.record_lookups(CacheOutcome::Coalesced, n_coalesced);
			recorder.record_lookups(CacheOutcome::Stale, n_stale);

			current_span.record(CACHE_MISSES_COUNT, n_missed);
			current_span.record(CACHE_COALESCED_COUNT, n_coalesced);

			match error {
				Some(e) => Err(ProviderError::unshare(e)),
				None => Ok(found),
			}
		}
		.instrument(span)
	}
}

/// Load a value that missed into its cache, coalesced with loads of the same
/// key from other callers, see [`settle`]
async fn load_missed<K, S>(
	source: &S,
	managed: &ManagedCache<K, ArcValue<S, K>>,
	cache: &Cache<K, CacheValue<ArcValue<S, K>>>,
	key: K,
	started: u64,
) -> Result<(ArcValue<S, K>, CacheOutcome), ProviderError<SourceError<S, K>>>
where
	K: CacheKey,
	S: Source<K>,
{
	let recorder = managed.recorder();

	let load = async {
		let generation = managed.generation();
		let value = timed(recorder, load_one(key, source)).await?;

		Ok::<_, ProviderError<_>>(CacheValue::new(value, generation))
	};

	let entry = cache
		.entry(key)
		.or_try_insert_with(load)
		.await
		.map_err(ProviderError::unshare)?;

	match settle(cache, managed, &key, entry, started).await {
		Settled::Ready(value, outcome) => Ok((value, outcome)),
		Settled::Stale => {
			let value = timed(recorder, load_one(key, source)).await?;

			Ok((value, CacheOutcome::Stale))
		},
	}
}

/// What became of one key of [`load_missed_many`]
type MissedResult<S, K> =
	Result<Settled<ArcValue<S, K>>, Arc<ProviderError<SourceError<S, K>>>>;

/// Load the values of keys that missed into their cache with one shared
/// batch load, each coalesced with loads of the same key from other callers,
/// see [`settle`]
async fn load_missed_many<K, S>(
	source: &S,
	managed: &ManagedCache<K, ArcValue<S, K>>,
	cache: &Cache<K, CacheValue<ArcValue<S, K>>>,
	misses: Arc<[K]>,
	started: u64,
) -> Vec<(K, MissedResult<S, K>)>
where
	K: CacheKey,
	S: Source<K>,
{
	let recorder = managed.recorder();

	// Driven by whichever per-key load polls it first. Its values sit behind
	// a mutex so every key can move its own value out instead of cloning
	let batch_size = misses.len();
	let batch_keys = misses.clone();
	let batch = async move {
		let generation = managed.generation();
		let rows = timed(recorder, load_batch(batch_keys, source)).await;

		recorder.record_batch(batch_size);

		rows.map(|rows| (Arc::new(Mutex::new(rows)), generation))
			.map_err(Arc::new)
	}
	.shared();

	let per_key = misses.iter().map(|&key| {
		let batch = batch.clone();

		let load = async move {
			let (rows, generation) =
				batch.await.map_err(ProviderError::Shared)?;
			let value = rows
				.lock()
				.unwrap_or_else(PoisonError::into_inner)
				.remove(&key);

			value
				.map(|value| CacheValue::new(Arc::new(value), generation))
				.ok_or_else(not_found::<K, S>)
		};

		async move {
			let result = match cache.entry(key).or_try_insert_with(load).await {
				Ok(entry) => {
					Ok(settle(cache, managed, &key, entry, started).await)
				},
				Err(e) => Err(e),
			};

			(key, result)
		}
	});

	join_all(per_key).await
}

/// What a lookup that missed got from the entry of its key
enum Settled<V> {
	/// The value, and how it was got
	Ready(V, CacheOutcome),
	/// It joined a load that started before an invalidation the lookup came
	/// after: the lookup must load the value itself
	Stale,
}

/// Settle what a lookup that started at generation `started` got from the
/// entry of a key it missed:
/// - a value it loaded itself is evicted again if an invalidation came in
///   during the load, which may have read what the invalidating write replaced.
///   The lookup started before that invalidation, so it may still use the
///   value.
/// - a value it joined the load of is stale if that load started before an
///   invalidation the lookup came after, eg. the read-back of a write
///
/// A lookup that hits a value in the short window between such an insert and
/// its eviction may still get it, but the value is never kept. Generations
/// are per cache, not per key: an invalidation only costs racing loads of
/// other keys a reload, never correctness.
async fn settle<K, V>(
	cache: &Cache<K, CacheValue<V>>,
	managed: &ManagedCache<K, V>,
	key: &K,
	entry: Entry<K, CacheValue<V>>,
	started: u64,
) -> Settled<V>
where
	K: Eq + Hash + Send + Sync + 'static,
	V: Clone + Send + Sync + 'static,
{
	let is_fresh = entry.is_fresh();
	let CacheValue { value, generation } = entry.into_value();

	if is_fresh {
		if managed.generation() != generation {
			cache.invalidate(key).await;
		}

		return Settled::Ready(value, CacheOutcome::Miss);
	}

	if generation < started {
		return Settled::Stale;
	}

	Settled::Ready(value, CacheOutcome::Coalesced)
}

/// Get the cached values of the given keys, returning them along with the
/// keys that missed
///
/// The misses are compacted to the front of `keys` so no second list is
/// needed
async fn split_hits<K, V>(
	cache: &Cache<K, CacheValue<V>>,
	mut keys: Vec<K>,
) -> (HashMap<K, V>, Vec<K>)
where
	K: CacheKey,
	V: Clone + Send + Sync + 'static,
{
	let mut found = HashMap::with_capacity(keys.len());

	let mut last_miss_idx = 0;
	for i in 0..keys.len() {
		let key = keys[i];

		if let Some(loaded) = cache.get(&key).await {
			found.insert(key, loaded.value);
		} else {
			keys[last_miss_idx] = key;
			last_miss_idx += 1;
		}
	}
	keys.truncate(last_miss_idx);

	(found, keys)
}

/// Time a load of values into a cache, and record its duration
///
/// Not found errors aren't failures of the load, so they are recorded
/// without an `error.type`
async fn timed<T, E, F>(
	recorder: &CacheRecorder,
	load: F,
) -> Result<T, ProviderError<E>>
where
	E: ErrorType,
	F: Future<Output = Result<T, ProviderError<E>>>,
{
	let start = Instant::now();
	let result = load.await;

	let error_type = match &result {
		Err(e) if !e.is_not_found() => Some(e.error_type()),
		_ => None,
	};
	recorder.record_load(start.elapsed(), error_type);

	result
}

#[cfg(test)]
mod tests {
	use super::group_for_keys;

	#[test]
	fn group_for_keys_yields_entry_for_every_key() {
		let rows = vec![(1, "a"), (1, "b"), (3, "c"), (4, "not requested")];
		let map = group_for_keys([1, 2, 3], rows, |p| p);

		assert_eq!(map.len(), 3);
		assert_eq!(map[&1], vec!["a", "b"]);
		assert_eq!(map[&2], Vec::<&str>::new());
		assert_eq!(map[&3], vec!["c"]);
	}
}
