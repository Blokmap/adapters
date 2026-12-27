//! Cache metrics
//!
//! Spans of cache lookups are DEBUG level, so production behaviour of the
//! caches comes from these metrics instead

use std::sync::{Arc, LazyLock};
use std::time::Duration;

use moka::notification::RemovalCause;
use opentelemetry::metrics::{Counter, Histogram};
use opentelemetry::{KeyValue, global};
use opentelemetry_semantic_conventions::attribute::ERROR_TYPE;

use crate::{
	CACHE_COLLECTION_NAME,
	CACHE_EVICTION_CAUSE,
	CACHE_OUTCOME,
	Caches,
};

const LOAD_DURATION_BUCKETS: [f64; 9] =
	[0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0];

const BATCH_SIZE_BUCKETS: [f64; 9] =
	[1.0, 2.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0];

struct CacheMetrics {
	requests:      Counter<u64>,
	load_duration: Histogram<f64>,
	batch_size:    Histogram<u64>,
	evictions:     Counter<u64>,
}

/// The cache instruments
///
/// Created on first use, which must come after the global meter provider is
/// set up or they will be no-ops
static CACHE_METRICS: LazyLock<CacheMetrics> = LazyLock::new(|| {
	let meter = global::meter("blokmap.core.metrics.cache");

	let requests = meter
		.u64_counter("blokmap.cache.requests")
		.with_description("Cache lookups by outcome")
		.with_unit("{request}")
		.build();

	let load_duration = meter
		.f64_histogram("blokmap.cache.load.duration")
		.with_description("Duration of loading values on a cache miss")
		.with_unit("s")
		.with_boundaries(LOAD_DURATION_BUCKETS.to_vec())
		.build();

	let batch_size = meter
		.u64_histogram("blokmap.cache.batch.size")
		.with_description("Keys loaded per batched cache miss")
		.with_unit("{key}")
		.with_boundaries(BATCH_SIZE_BUCKETS.to_vec())
		.build();

	let evictions = meter
		.u64_counter("blokmap.cache.evictions")
		.with_description("Cache entries removed, by cause")
		.with_unit("{entry}")
		.build();

	CacheMetrics { requests, load_duration, batch_size, evictions }
});

/// The outcome of a cache lookup
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CacheOutcome {
	/// The value was in the cache
	Hit,
	/// The value wasn't cached, and was loaded by this lookup
	Miss,
	/// The value wasn't cached, but another lookup was already loading it
	Coalesced,
	/// The value another lookup loaded may predate an invalidation this
	/// lookup came after, so it was loaded again, uncached
	Stale,
}

impl CacheOutcome {
	#[must_use]
	pub fn as_str(self) -> &'static str {
		match self {
			Self::Hit => "hit",
			Self::Miss => "miss",
			Self::Coalesced => "coalesced",
			Self::Stale => "stale",
		}
	}
}

/// Records the metrics of a single cache, with its attributes built once
#[derive(Debug)]
pub(crate) struct CacheRecorder {
	name:      KeyValue,
	hit:       [KeyValue; 2],
	miss:      [KeyValue; 2],
	coalesced: [KeyValue; 2],
	stale:     [KeyValue; 2],
}

impl CacheRecorder {
	pub(crate) fn new(name: &'static str) -> Self {
		let name = KeyValue::new(CACHE_COLLECTION_NAME, name);
		let with_outcome = |outcome: CacheOutcome| {
			[name.clone(), KeyValue::new(CACHE_OUTCOME, outcome.as_str())]
		};

		Self {
			hit: with_outcome(CacheOutcome::Hit),
			miss: with_outcome(CacheOutcome::Miss),
			coalesced: with_outcome(CacheOutcome::Coalesced),
			stale: with_outcome(CacheOutcome::Stale),
			name,
		}
	}

	/// Record `count` lookups with the same outcome
	pub(crate) fn record_lookups(&self, outcome: CacheOutcome, count: usize) {
		if count == 0 {
			return;
		}

		let attributes = match outcome {
			CacheOutcome::Hit => &self.hit,
			CacheOutcome::Miss => &self.miss,
			CacheOutcome::Coalesced => &self.coalesced,
			CacheOutcome::Stale => &self.stale,
		};

		CACHE_METRICS.requests.add(count as u64, attributes);
	}

	/// Record the duration of a load, with the `error.type` if it failed
	pub(crate) fn record_load(
		&self,
		duration: Duration,
		error_type: Option<&'static str>,
	) {
		let duration = duration.as_secs_f64();

		match error_type {
			None => {
				CACHE_METRICS
					.load_duration
					.record(duration, std::slice::from_ref(&self.name));
			},
			Some(error_type) => {
				let attributes =
					[self.name.clone(), KeyValue::new(ERROR_TYPE, error_type)];
				CACHE_METRICS.load_duration.record(duration, &attributes);
			},
		}
	}

	/// Record the number of keys loaded in one batch
	pub(crate) fn record_batch(&self, size: usize) {
		CACHE_METRICS
			.batch_size
			.record(size as u64, std::slice::from_ref(&self.name));
	}
}

/// Count an eviction from the cache named `name`
pub(crate) fn record_eviction(name: &'static str, cause: RemovalCause) {
	let cause = match cause {
		RemovalCause::Expired => "expired",
		RemovalCause::Explicit => "explicit",
		RemovalCause::Replaced => "replaced",
		RemovalCause::Size => "size",
	};

	let attributes = [
		KeyValue::new(CACHE_COLLECTION_NAME, name),
		KeyValue::new(CACHE_EVICTION_CAUSE, cause),
	];

	CACHE_METRICS.evictions.add(1, &attributes);
}

/// Exports the size of every cache in a [`Caches`] registry
pub struct CacheMetricsService;

impl CacheMetricsService {
	/// Register the observable `blokmap.cache.entries` and
	/// `blokmap.cache.capacity` gauges
	pub fn start(caches: Arc<Caches>) {
		let meter = global::meter("blokmap.core.metrics.cache");

		let entries_caches = caches.clone();
		meter
			.u64_observable_gauge("blokmap.cache.entries")
			.with_description("Approximate number of entries in a cache")
			.with_unit("{entry}")
			.with_callback(move |observer| {
				for cache in entries_caches.iter_generic() {
					observer.observe(
						cache.entry_count(),
						&[KeyValue::new(CACHE_COLLECTION_NAME, cache.name())],
					);
				}
			})
			.build();

		meter
			.u64_observable_gauge("blokmap.cache.capacity")
			.with_description("Maximum number of entries in a cache")
			.with_unit("{entry}")
			.with_callback(move |observer| {
				for cache in caches.iter_generic() {
					observer.observe(
						cache.config().capacity,
						&[KeyValue::new(CACHE_COLLECTION_NAME, cache.name())],
					);
				}
			})
			.build();
	}
}
