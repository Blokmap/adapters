//! Metrics recorded by the caching provider
//!
//! The instruments are bound to the global meter provider on first use, so
//! everything runs in a single test after setting that up

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use cache::{
	CacheConfig,
	CacheMetricsService,
	CacheValue,
	Caches,
	CachingProvider,
	ManagedCache,
	Provider,
	Source,
};
use error_type::ErrorType;
use opentelemetry::{Key, KeyValue, Value, global};
use opentelemetry_sdk::metrics::data::{
	AggregatedMetrics,
	MetricData,
	ScopeMetrics,
};
use opentelemetry_sdk::metrics::{
	InMemoryMetricExporter,
	PeriodicReader,
	SdkMeterProvider,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Id(u32);

#[derive(Debug, thiserror::Error, ErrorType)]
#[error("boom")]
struct Boom;

#[derive(Default)]
struct FakeSource {
	fail: AtomicBool,
}

impl Source<Id> for FakeSource {
	type Error = Boom;
	type Value = u32;

	const NAME: &'static str = "id";

	async fn load_many(
		&self,
		keys: Arc<[Id]>,
	) -> Result<HashMap<Id, u32>, Boom> {
		// Stay pending for a while so concurrent callers overlap
		for _ in 0..10 {
			tokio::task::yield_now().await;
		}

		if self.fail.load(Ordering::SeqCst) {
			return Err(Boom);
		}

		Ok(keys.iter().map(|&k| (k, k.0)).collect())
	}
}

/// A single exported metric data point: its attributes and value
#[derive(Debug)]
struct Point {
	attributes: Vec<KeyValue>,
	/// The value of a sum or gauge, the count of a histogram
	value:      f64,
	/// The sum of a histogram
	sum:        f64,
}

impl Point {
	fn attribute(&self, key: &str) -> Option<&Value> {
		self.attributes
			.iter()
			.find(|kv| kv.key == Key::from(key.to_owned()))
			.map(|kv| &kv.value)
	}

	fn has(&self, key: &str, value: &str) -> bool {
		self.attribute(key).is_some_and(|v| v.as_str() == value)
	}
}

#[allow(clippy::cast_precision_loss)]
fn points(exporter: &InMemoryMetricExporter, name: &str) -> Vec<Point> {
	fn collect<T: Copy>(data: &MetricData<T>, f: fn(T) -> f64) -> Vec<Point> {
		let point = |attributes: Vec<KeyValue>, value, sum| {
			Point { attributes, value, sum }
		};

		match data {
			MetricData::Sum(sum) => {
				sum.data_points()
					.map(|p| {
						point(
							p.attributes().cloned().collect(),
							f(p.value()),
							0.0,
						)
					})
					.collect()
			},
			MetricData::Gauge(gauge) => {
				gauge
					.data_points()
					.map(|p| {
						point(
							p.attributes().cloned().collect(),
							f(p.value()),
							0.0,
						)
					})
					.collect()
			},
			MetricData::Histogram(histogram) => {
				histogram
					.data_points()
					.map(|p| {
						point(
							p.attributes().cloned().collect(),
							p.count() as f64,
							f(p.sum()),
						)
					})
					.collect()
			},
			MetricData::ExponentialHistogram(_) => Vec::new(),
		}
	}

	let metrics = exporter.get_finished_metrics().unwrap();
	// Cumulative temporality: the last export holds the totals
	let last = metrics.last().expect("no metrics exported");

	last.scope_metrics()
		.flat_map(ScopeMetrics::metrics)
		.filter(|metric| metric.name() == name)
		.flat_map(|metric| {
			match metric.data() {
				AggregatedMetrics::F64(data) => collect(data, |v| v),
				// The recorded values are small, precision loss doesn't matter
				AggregatedMetrics::U64(data) => collect(data, |v| v as f64),
				AggregatedMetrics::I64(data) => collect(data, |v| v as f64),
			}
		})
		.collect()
}

fn find<'p>(
	points: &'p [Point],
	filters: &[(&str, &str)],
) -> Option<&'p Point> {
	points.iter().find(|p| filters.iter().all(|(key, value)| p.has(key, value)))
}

#[tokio::test]
async fn provider_records_cache_metrics() {
	let exporter = InMemoryMetricExporter::default();
	let meter_provider = SdkMeterProvider::builder()
		.with_reader(PeriodicReader::builder(exporter.clone()).build())
		.build();
	global::set_meter_provider(meter_provider.clone());

	let caches =
		Arc::new(Caches::default().register::<Id, FakeSource>(CacheConfig {
			capacity: 1_000,
			tti:      None,
			ttl:      None,
		}));
	CacheMetricsService::start(caches.clone());

	let provider = CachingProvider::new(FakeSource::default(), caches.clone());

	// miss, then hit
	provider.get(Id(1)).await.unwrap();
	provider.get(Id(1)).await.unwrap();
	// 1 hit, 2 misses loaded in one batch
	provider.get_many(&[Id(1), Id(2), Id(3)]).await.unwrap();
	// miss + coalesced
	let (a, b) = tokio::join!(provider.get(Id(4)), provider.get(Id(4)));
	a.unwrap();
	b.unwrap();
	// a failing load is a miss, and a load with an error type
	provider.source().fail.store(true, Ordering::SeqCst);
	provider.get(Id(5)).await.unwrap_err();
	provider.source().fail.store(false, Ordering::SeqCst);
	// explicit eviction
	caches.invalidate::<_, FakeSource>(&Id(1)).await;
	// size evictions
	let small = ManagedCache::<u32, u32>::new(
		"small",
		CacheConfig { capacity: 1, tti: None, ttl: None },
	);
	let small = small.handle();
	for i in 0..5 {
		small.insert(i, CacheValue::new(i, 0)).await;
		small.run_pending_tasks().await;
	}

	meter_provider.force_flush().unwrap();

	let requests = points(&exporter, "blokmap.cache.requests");
	let count = |outcome| {
		find(
			&requests,
			&[
				("blokmap.cache.collection.name", "id"),
				("blokmap.cache.outcome", outcome),
			],
		)
		.map_or(0.0, |p| p.value)
	};
	assert_eq!(count("hit"), 2.0, "{requests:#?}");
	assert_eq!(count("miss"), 5.0, "{requests:#?}");
	assert_eq!(count("coalesced"), 1.0, "{requests:#?}");

	let loads = points(&exporter, "blokmap.cache.load.duration");
	let ok_loads = loads
		.iter()
		.filter(|p| p.attribute("error.type").is_none())
		.map(|p| p.value)
		.sum::<f64>();
	assert_eq!(ok_loads, 3.0, "{loads:#?}");
	let failed = find(&loads, &[("error.type", "boom")]).expect("{loads:#?}");
	assert_eq!(failed.value, 1.0);

	let batches = points(&exporter, "blokmap.cache.batch.size");
	let batch = find(&batches, &[("blokmap.cache.collection.name", "id")])
		.expect("no batch size recorded");
	assert_eq!((batch.value, batch.sum), (1.0, 2.0));

	let evictions = points(&exporter, "blokmap.cache.evictions");
	let explicit = find(
		&evictions,
		&[
			("blokmap.cache.collection.name", "id"),
			("blokmap.cache.eviction.cause", "explicit"),
		],
	)
	.expect("no explicit eviction recorded");
	assert_eq!(explicit.value, 1.0);
	let size = find(
		&evictions,
		&[
			("blokmap.cache.collection.name", "small"),
			("blokmap.cache.eviction.cause", "size"),
		],
	)
	.expect("no size eviction recorded");
	assert!(size.value >= 1.0, "{evictions:#?}");

	let capacity = points(&exporter, "blokmap.cache.capacity");
	let capacity = find(&capacity, &[("blokmap.cache.collection.name", "id")])
		.expect("no capacity recorded");
	assert_eq!(capacity.value, 1_000.0);

	let entries = points(&exporter, "blokmap.cache.entries");
	assert!(
		find(&entries, &[("blokmap.cache.collection.name", "id")]).is_some(),
		"{entries:#?}"
	);
}
