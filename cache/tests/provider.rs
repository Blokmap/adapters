//! Behaviour of the providers against an in-memory [`Source`]

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use cache::{
	CacheConfig,
	Caches,
	CachingProvider,
	FreshProvider,
	Provider,
	Source,
};
use error_type::ErrorType;
use tokio::sync::Semaphore;

/// Keys from this value on don't exist in the [`FakeSource`]
const MISSING: u32 = 100;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Id(u32);

/// A key type that never gets a cache registered
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Uncached(u32);

#[derive(Debug, thiserror::Error, ErrorType)]
#[error("boom")]
struct Boom;

/// A source that records every batch it is asked for
#[derive(Default)]
struct FakeSource {
	calls: Mutex<Vec<Vec<u32>>>,
	fail:  AtomicBool,
}

impl FakeSource {
	fn calls(&self) -> Vec<Vec<u32>> { self.calls.lock().unwrap().clone() }

	fn set_failing(&self, fail: bool) {
		self.fail.store(fail, Ordering::SeqCst);
	}

	async fn load(&self, ids: Vec<u32>) -> Result<Vec<u32>, Boom> {
		self.calls.lock().unwrap().push(ids.clone());

		// Stay pending for a while so concurrent callers overlap
		for _ in 0..10 {
			tokio::task::yield_now().await;
		}

		if self.fail.load(Ordering::SeqCst) {
			return Err(Boom);
		}

		Ok(ids.into_iter().filter(|&id| id < MISSING).collect())
	}
}

impl Source<Id> for FakeSource {
	type Error = Boom;
	type Value = String;

	const NAME: &'static str = "id";

	async fn load_many(
		&self,
		keys: Arc<[Id]>,
	) -> Result<HashMap<Id, String>, Boom> {
		let ids = self.load(keys.iter().map(|k| k.0).collect()).await?;

		Ok(ids.into_iter().map(|id| (Id(id), format!("v{id}"))).collect())
	}
}

impl Source<Uncached> for FakeSource {
	type Error = Boom;
	type Value = u32;

	const NAME: &'static str = "uncached";

	async fn load_many(
		&self,
		keys: Arc<[Uncached]>,
	) -> Result<HashMap<Uncached, u32>, Boom> {
		let ids = self.load(keys.iter().map(|k| k.0).collect()).await?;

		Ok(ids.into_iter().map(|id| (Uncached(id), id)).collect())
	}
}

fn caches() -> Arc<Caches> {
	Arc::new(Caches::default().register::<Id, FakeSource>(CacheConfig {
		capacity: 1_000,
		tti:      None,
		ttl:      None,
	}))
}

#[tokio::test]
async fn miss_then_hit_loads_once() {
	let caches = caches();
	let provider = CachingProvider::new(FakeSource::default(), caches.clone());

	assert_eq!(*provider.get(Id(1)).await.unwrap(), "v1");
	assert_eq!(*provider.get(Id(1)).await.unwrap(), "v1");

	assert_eq!(provider.source().calls(), vec![vec![1]]);
}

#[tokio::test]
async fn concurrent_gets_are_coalesced() {
	let caches = caches();
	let provider = CachingProvider::new(FakeSource::default(), caches.clone());

	let (a, b) = tokio::join!(provider.get(Id(1)), provider.get(Id(1)));

	assert_eq!(*a.unwrap(), "v1");
	assert_eq!(*b.unwrap(), "v1");
	assert_eq!(provider.source().calls(), vec![vec![1]]);
}

#[tokio::test]
async fn get_many_batches_only_the_deduplicated_misses() {
	let caches = caches();
	let provider = CachingProvider::new(FakeSource::default(), caches.clone());

	provider.get(Id(2)).await.unwrap();

	let values =
		provider.get_many(&[Id(3), Id(1), Id(2), Id(3), Id(1)]).await.unwrap();

	assert_eq!(values.len(), 3);
	assert_eq!(*values[&Id(1)], "v1");
	assert_eq!(*values[&Id(2)], "v2");
	assert_eq!(*values[&Id(3)], "v3");
	assert_eq!(provider.source().calls(), vec![vec![2], vec![1, 3]]);

	// Everything is cached now
	provider.get_many(&[Id(1), Id(2), Id(3)]).await.unwrap();
	assert_eq!(provider.source().calls().len(), 2);
}

/// Each call batches every key it missed at lookup time, so overlapping keys
/// can be part of both batches. Coalescing happens when values are inserted:
/// both callers still get every value
#[tokio::test]
async fn concurrent_get_many_calls_overlap_safely() {
	let caches = caches();
	let provider = CachingProvider::new(FakeSource::default(), caches.clone());

	let (a, b) = tokio::join!(
		provider.get_many(&[Id(1), Id(2)]),
		provider.get_many(&[Id(2), Id(3)]),
	);

	let (a, b) = (a.unwrap(), b.unwrap());
	assert_eq!(*a[&Id(1)], "v1");
	assert_eq!(*a[&Id(2)], "v2");
	assert_eq!(*b[&Id(2)], "v2");
	assert_eq!(*b[&Id(3)], "v3");

	let mut calls = provider.source().calls();
	calls.sort();
	assert_eq!(calls, vec![vec![1, 2], vec![2, 3]]);

	// All three are cached now
	provider.get_many(&[Id(1), Id(2), Id(3)]).await.unwrap();
	assert_eq!(provider.source().calls().len(), 2);
}

#[tokio::test]
async fn not_found_is_not_cached() {
	let caches = caches();
	let provider = CachingProvider::new(FakeSource::default(), caches.clone());

	let err = provider.get(Id(MISSING)).await.unwrap_err();
	assert!(err.is_not_found());
	assert_eq!(err.error_type(), "not_found");
	assert_eq!(err.to_string(), "id not found");

	assert!(provider.get(Id(MISSING)).await.unwrap_err().is_not_found());
	assert_eq!(provider.source().calls().len(), 2);
}

#[tokio::test]
async fn get_many_leaves_out_missing_keys() {
	let caches = caches();
	let provider = CachingProvider::new(FakeSource::default(), caches.clone());

	let values = provider.get_many(&[Id(1), Id(MISSING)]).await.unwrap();

	assert_eq!(values.len(), 1);
	assert!(values.contains_key(&Id(1)));

	// The missing key wasn't cached, so it is asked for again
	provider.get_many(&[Id(1), Id(MISSING)]).await.unwrap();
	assert_eq!(
		provider.source().calls(),
		vec![vec![1, MISSING], vec![MISSING]]
	);
}

#[tokio::test]
async fn source_errors_reach_every_caller_and_are_not_cached() {
	let caches = caches();
	let provider = CachingProvider::new(FakeSource::default(), caches.clone());
	provider.source().set_failing(true);

	// The error may come back wrapped in `Shared` if moka still held a
	// reference to it
	let err = provider.get(Id(1)).await.unwrap_err();
	assert!(matches!(err.source_error(), Some(Boom)));
	assert_eq!(err.error_type(), "boom");
	assert_eq!(err.to_string(), "boom");

	let (a, b) =
		tokio::join!(provider.get_many(&[Id(1), Id(2)]), provider.get(Id(2)),);
	for err in [a.unwrap_err(), b.unwrap_err()] {
		assert!(err.source_error().is_some());
		assert!(!err.is_not_found());
	}

	provider.source().set_failing(false);
	assert_eq!(*provider.get(Id(1)).await.unwrap(), "v1");
}

#[tokio::test]
async fn invalidation_forces_a_reload() {
	let caches = caches();
	let provider = CachingProvider::new(FakeSource::default(), caches.clone());

	provider.get_many(&[Id(1), Id(2)]).await.unwrap();

	caches.invalidate::<_, FakeSource>(&Id(1)).await;
	provider.get_many(&[Id(1), Id(2)]).await.unwrap();
	assert_eq!(provider.source().calls(), vec![vec![1, 2], vec![1]]);

	caches.invalidate_if::<Id, FakeSource, _>(|key, _| key.0 == 2);
	provider.get(Id(2)).await.unwrap();
	assert_eq!(provider.source().calls().len(), 3);

	caches.invalidate_all::<Id, FakeSource>();
	provider.get_many(&[Id(1), Id(2)]).await.unwrap();
	assert_eq!(provider.source().calls().len(), 4);
}

#[tokio::test]
async fn keys_without_a_cache_always_hit_the_source() {
	let caches = caches();
	let provider = CachingProvider::new(FakeSource::default(), caches.clone());

	assert_eq!(*provider.get(Uncached(1)).await.unwrap(), 1);
	provider.get(Uncached(1)).await.unwrap();
	let values = provider.get_many(&[Uncached(1), Uncached(1)]).await.unwrap();

	assert_eq!(values.len(), 1);
	assert_eq!(provider.source().calls(), vec![vec![1], vec![1], vec![1]]);
}

#[tokio::test]
async fn fresh_provider_always_hits_the_source() {
	let provider = FreshProvider::new(FakeSource::default());

	provider.get(Id(1)).await.unwrap();
	provider.get(Id(1)).await.unwrap();
	let values = provider.get_many(&[Id(2), Id(1), Id(2)]).await.unwrap();

	assert_eq!(values.len(), 2);
	assert_eq!(provider.source().calls(), vec![vec![1], vec![1], vec![1, 2]]);
}

/// A key of the [`GatedSource`]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Gated(u32);

/// A source whose loads read the current value, then wait for the gate:
/// like a query that read a row just before a write committed
#[derive(Clone)]
struct GatedSource {
	value: Arc<AtomicU32>,
	gate:  Arc<Semaphore>,
	loads: Arc<AtomicU32>,
}

impl GatedSource {
	/// A source with value 1 and a closed gate
	fn new() -> Self {
		Self {
			value: Arc::new(AtomicU32::new(1)),
			gate:  Arc::new(Semaphore::new(0)),
			loads: Arc::new(AtomicU32::new(0)),
		}
	}

	/// Change the value, as a write would
	fn write(&self, value: u32) { self.value.store(value, Ordering::SeqCst); }

	/// Let every load through, from now on
	fn open(&self) { self.gate.add_permits(Semaphore::MAX_PERMITS / 2); }

	fn loads(&self) -> u32 { self.loads.load(Ordering::SeqCst) }
}

impl Source<Gated> for GatedSource {
	type Error = Boom;
	type Value = u32;

	const NAME: &'static str = "gated";

	async fn load_many(
		&self,
		keys: Arc<[Gated]>,
	) -> Result<HashMap<Gated, u32>, Boom> {
		self.loads.fetch_add(1, Ordering::SeqCst);
		let value = self.value.load(Ordering::SeqCst);

		drop(self.gate.acquire().await.unwrap());

		Ok(keys.iter().map(|&key| (key, value)).collect())
	}
}

fn gated() -> (CachingProvider<GatedSource>, Arc<Caches>) {
	let caches =
		Caches::default().register::<Gated, GatedSource>(CacheConfig {
			capacity: 1_000,
			tti:      None,
			ttl:      None,
		});
	let caches = Arc::new(caches);

	(CachingProvider::new(GatedSource::new(), caches.clone()), caches)
}

/// Let spawned tasks run until they wait on something
async fn settle_tasks() {
	for _ in 0..50 {
		tokio::task::yield_now().await;
	}
}

#[tokio::test]
async fn a_load_racing_an_invalidation_is_not_kept() {
	let (provider, caches) = gated();
	let source = provider.source().clone();

	let loading = tokio::spawn({
		let provider = provider.clone();
		async move { *provider.get(Gated(1)).await.unwrap() }
	});
	settle_tasks().await;

	// A write commits and invalidates while the load holds the old value
	source.write(2);
	caches.invalidate::<_, GatedSource>(&Gated(1)).await;

	source.open();
	// It started before the invalidation, so it may still get the old value
	assert_eq!(loading.await.unwrap(), 1);

	// But it wasn't kept
	assert_eq!(*provider.get(Gated(1)).await.unwrap(), 2);
	assert_eq!(*provider.get(Gated(1)).await.unwrap(), 2);
	assert_eq!(source.loads(), 2);
}

#[tokio::test]
async fn a_lookup_after_an_invalidation_does_not_join_an_older_load() {
	for many in [false, true] {
		let (provider, caches) = gated();
		let source = provider.source().clone();

		let loading = tokio::spawn({
			let provider = provider.clone();
			async move { *provider.get(Gated(1)).await.unwrap() }
		});
		settle_tasks().await;

		source.write(2);
		caches.invalidate::<_, GatedSource>(&Gated(1)).await;

		// The read-back of the write joins the load still in flight
		let reading = tokio::spawn({
			let provider = provider.clone();
			async move {
				if many {
					*provider.get_many(&[Gated(1)]).await.unwrap()[&Gated(1)]
				} else {
					*provider.get(Gated(1)).await.unwrap()
				}
			}
		});
		settle_tasks().await;

		source.open();

		assert_eq!(loading.await.unwrap(), 1);
		assert_eq!(reading.await.unwrap(), 2, "get_many: {many}");
		assert_eq!(*provider.get(Gated(1)).await.unwrap(), 2);
	}
}
