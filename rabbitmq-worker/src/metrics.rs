//! RabbitMQ metrics
//!
//! The numbers to watch are the age of the oldest unpublished message and
//! the dropped messages: a growing age means the broker is unreachable or
//! refuses messages, and drops mean messages were lost. The messaging
//! metrics follow the semantic conventions.

use std::sync::{Arc, LazyLock, Mutex, Once, PoisonError, Weak};
use std::time::Duration;

use opentelemetry::metrics::{Counter, Gauge, Histogram, Meter};
use opentelemetry::{KeyValue, global};
use opentelemetry_semantic_conventions::attribute::{
	ERROR_TYPE,
	MESSAGING_DESTINATION_NAME,
	MESSAGING_OPERATION_NAME,
	MESSAGING_SYSTEM,
};
use opentelemetry_semantic_conventions::metric::{
	MESSAGING_CLIENT_CONSUMED_MESSAGES,
	MESSAGING_CLIENT_OPERATION_DURATION,
	MESSAGING_CLIENT_SENT_MESSAGES,
	MESSAGING_PROCESS_DURATION,
};
use tokio::time::Instant;

use crate::queue::Queue;
use crate::{RABBITMQ_DROP_REASON, RABBITMQ_WORKER};

const METER_NAME: &str = "blokmap.core.metrics.rabbitmq";

/// The `messaging.system` of every RabbitMQ operation
pub(crate) const SYSTEM: &str = "rabbitmq";

/// Histogram boundaries for messaging durations, as recommended by the
/// semantic conventions
const DURATION_BUCKETS: [f64; 14] = [
	0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5,
	10.0,
];

/// The RabbitMQ instruments
///
/// Created on first use, which must come after the global meter provider is
/// set up or they will be no-ops
pub(crate) static METRICS: LazyLock<RmqMetrics> =
	LazyLock::new(|| RmqMetrics::new(&global::meter(METER_NAME)));

/// The queues of every publisher of the process
pub(crate) static QUEUES: LazyLock<Arc<QueueRegistry>> =
	LazyLock::new(Arc::default);

pub(crate) struct RmqMetrics {
	/// How many messages have been sent \
	/// `messaging.client.sent.messages`
	sent:               Counter<u64>,
	/// How long a messaging operation took, from publish to confirm \
	/// `messaging.client.operation.duration`
	operation_duration: Histogram<f64>,
	/// How many messages have been consumed \
	/// `messaging.client.consumed.messages`
	consumed:           Counter<u64>,
	/// How long processing a message took \
	/// `messaging.process.duration`
	process_duration:   Histogram<f64>,
	/// How many messages have been dropped
	dropped:            Counter<u64>,
	/// Whether the connection to the broker is up
	connected:          Gauge<i64>,
}

impl RmqMetrics {
	pub(crate) fn new(meter: &Meter) -> Self {
		let sent = meter
			.u64_counter(MESSAGING_CLIENT_SENT_MESSAGES)
			.with_description("Messages the publishers tried to send")
			.with_unit("{message}")
			.build();

		let operation_duration = meter
			.f64_histogram(MESSAGING_CLIENT_OPERATION_DURATION)
			.with_description(
				"Time from publishing a message to its confirm by the broker",
			)
			.with_unit("s")
			.with_boundaries(DURATION_BUCKETS.to_vec())
			.build();

		let consumed = meter
			.u64_counter(MESSAGING_CLIENT_CONSUMED_MESSAGES)
			.with_description("Messages delivered to the consumers")
			.with_unit("{message}")
			.build();

		let process_duration = meter
			.f64_histogram(MESSAGING_PROCESS_DURATION)
			.with_description("Time the consumers took to process a message")
			.with_unit("s")
			.with_boundaries(DURATION_BUCKETS.to_vec())
			.build();

		let dropped = meter
			.u64_counter("blokmap.rabbitmq.publisher.dropped")
			.with_description(
				"Messages a publisher lost: refused when queued, refused by \
				 the broker too often, or still queued at shutdown",
			)
			.with_unit("{message}")
			.build();

		let connected = meter
			.i64_gauge("blokmap.rabbitmq.connected")
			.with_description("Whether the connection to the broker is up")
			.build();

		Self {
			sent,
			operation_duration,
			consumed,
			process_duration,
			dropped,
			connected,
		}
	}

	/// Record a message the broker confirmed, or that failed with
	/// `error_type`
	pub(crate) fn sent(
		&self,
		destination: &str,
		error_type: Option<&'static str>,
		duration: Duration,
	) {
		let attributes =
			operation_attributes("publish", destination, error_type);

		self.sent.add(1, &attributes);
		self.operation_duration.record(duration.as_secs_f64(), &attributes);
	}

	/// Record a delivery a consumer processed, that failed with `error_type`
	pub(crate) fn processed(
		&self,
		queue: &str,
		error_type: Option<&'static str>,
		duration: Duration,
	) {
		let attributes = operation_attributes("process", queue, error_type);

		self.consumed.add(1, &attributes);
		self.process_duration.record(duration.as_secs_f64(), &attributes);
	}

	/// Record that one or more messages were dropped
	pub(crate) fn dropped(
		&self,
		worker: &'static str,
		reason: &'static str,
		count: u64,
	) {
		if count == 0 {
			return;
		}

		self.dropped.add(
			count,
			&[
				KeyValue::new(RABBITMQ_WORKER, worker),
				KeyValue::new(RABBITMQ_DROP_REASON, reason),
			],
		);
	}

	/// Mark the connection as active
	pub(crate) fn set_connected(&self, is_connected: bool) {
		self.connected.record(i64::from(is_connected), &[]);
	}
}

/// The attributes of a messaging operation
fn operation_attributes(
	operation: &'static str,
	destination: &str,
	error_type: Option<&'static str>,
) -> Vec<KeyValue> {
	let mut attributes = vec![
		KeyValue::new(MESSAGING_SYSTEM, SYSTEM),
		KeyValue::new(MESSAGING_OPERATION_NAME, operation),
		KeyValue::new(MESSAGING_DESTINATION_NAME, destination.to_owned()),
	];

	if let Some(error_type) = error_type {
		attributes.push(KeyValue::new(ERROR_TYPE, error_type));
	}

	attributes
}

/// The queues of the live publishers, for the queue gauges
#[derive(Debug, Default)]
pub(crate) struct QueueRegistry {
	queues: Mutex<Vec<(&'static str, Weak<Queue>)>>,
}

impl QueueRegistry {
	pub(crate) fn add(&self, worker: &'static str, queue: &Arc<Queue>) {
		self.queues
			.lock()
			.unwrap_or_else(PoisonError::into_inner)
			.push((worker, Arc::downgrade(queue)));
	}

	/// The live queues, forgetting those that are gone
	fn live(&self) -> Vec<(&'static str, Arc<Queue>)> {
		let mut queues =
			self.queues.lock().unwrap_or_else(PoisonError::into_inner);

		queues.retain(|(_, queue)| queue.strong_count() > 0);

		queues
			.iter()
			.filter_map(|(worker, queue)| Some((*worker, queue.upgrade()?)))
			.collect()
	}
}

/// Register the observable `blokmap.rabbitmq.publisher.queued` and
/// `blokmap.rabbitmq.publisher.oldest_age` gauges, per publisher
///
/// Holds the registry weakly, so they report nothing once it is gone
pub(crate) fn register_queue_gauges(
	meter: &Meter,
	registry: &Arc<QueueRegistry>,
) {
	let queued = Arc::downgrade(registry);
	meter
		.u64_observable_gauge("blokmap.rabbitmq.publisher.queued")
		.with_description(
			"Messages queued by a publisher and not yet confirmed by the \
			 broker",
		)
		.with_unit("{message}")
		.with_callback(move |observer| {
			let Some(registry) = queued.upgrade() else {
				return;
			};

			for (worker, queue) in registry.live() {
				observer.observe(
					queue.len() as u64,
					&[KeyValue::new(RABBITMQ_WORKER, worker)],
				);
			}
		})
		.build();

	let oldest_age = Arc::downgrade(registry);
	meter
		.f64_observable_gauge("blokmap.rabbitmq.publisher.oldest_age")
		.with_description(
			"How long the oldest message of a publisher that is not yet \
			 confirmed by the broker has been waiting, 0 if none",
		)
		.with_unit("s")
		.with_callback(move |observer| {
			let Some(registry) = oldest_age.upgrade() else {
				return;
			};

			let now = Instant::now();

			for (worker, queue) in registry.live() {
				observer.observe(
					queue.oldest_age(now).as_secs_f64(),
					&[KeyValue::new(RABBITMQ_WORKER, worker)],
				);
			}
		})
		.build();
}

/// Register a queue for the gauges on the global meter provider, which are
/// registered on first use
pub(crate) fn register_queue(worker: &'static str, queue: &Arc<Queue>) {
	static GAUGES: Once = Once::new();

	GAUGES.call_once(|| {
		register_queue_gauges(&global::meter(METER_NAME), &QUEUES);
	});

	QUEUES.add(worker, queue);
}

#[cfg(test)]
pub(crate) mod tests {
	use opentelemetry::metrics::MeterProvider;
	use opentelemetry::trace::SpanContext;
	use opentelemetry_sdk::metrics::data::{
		AggregatedMetrics,
		MetricData,
		ResourceMetrics,
		ScopeMetrics,
	};
	use opentelemetry_sdk::metrics::{
		InMemoryMetricExporter,
		PeriodicReader,
		SdkMeterProvider,
	};

	use super::*;
	use crate::publisher::OutgoingMessage;
	use crate::queue::RMQMessageEnvelope;

	fn provider() -> (SdkMeterProvider, InMemoryMetricExporter) {
		let exporter = InMemoryMetricExporter::default();
		let reader = PeriodicReader::builder(exporter.clone()).build();
		let provider = SdkMeterProvider::builder().with_reader(reader).build();

		(provider, exporter)
	}

	/// The data points of a metric as `(attributes, value)`, from the last
	/// export; histograms give their count
	#[allow(clippy::cast_precision_loss)]
	fn points(
		exported: &[ResourceMetrics],
		name: &str,
	) -> Vec<(Vec<(String, String)>, f64)> {
		fn attributes<'a>(
			attributes: impl Iterator<Item = &'a KeyValue>,
		) -> Vec<(String, String)> {
			let mut attributes: Vec<(String, String)> = attributes
				.map(|kv| (kv.key.to_string(), kv.value.to_string()))
				.collect();

			attributes.sort();

			attributes
		}

		let mut points = vec![];

		let metrics = exported
			.iter()
			.rev()
			.take(1)
			.flat_map(ResourceMetrics::scope_metrics)
			.flat_map(ScopeMetrics::metrics)
			.filter(|metric| metric.name() == name);

		for metric in metrics {
			match metric.data() {
				AggregatedMetrics::U64(MetricData::Sum(sum)) => {
					for point in sum.data_points() {
						points.push((
							attributes(point.attributes()),
							point.value() as f64,
						));
					}
				},
				AggregatedMetrics::U64(MetricData::Gauge(gauge)) => {
					for point in gauge.data_points() {
						points.push((
							attributes(point.attributes()),
							point.value() as f64,
						));
					}
				},
				AggregatedMetrics::I64(MetricData::Gauge(gauge)) => {
					for point in gauge.data_points() {
						points.push((
							attributes(point.attributes()),
							point.value() as f64,
						));
					}
				},
				AggregatedMetrics::F64(MetricData::Gauge(gauge)) => {
					for point in gauge.data_points() {
						points.push((
							attributes(point.attributes()),
							point.value(),
						));
					}
				},
				AggregatedMetrics::F64(MetricData::Histogram(histogram)) => {
					for point in histogram.data_points() {
						points.push((
							attributes(point.attributes()),
							point.count() as f64,
						));
					}
				},
				_ => {},
			}
		}

		points.sort_by(|a, b| a.0.cmp(&b.0));

		points
	}

	fn attrs(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
		pairs.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect()
	}

	#[test]
	fn records_messaging_operations() {
		let (provider, exporter) = provider();
		let metrics = RmqMetrics::new(&provider.meter("test"));

		metrics.sent("notifications.cancel", None, Duration::from_millis(3));
		metrics.sent(
			"notifications.cancel",
			Some("rabbitmq_channel_closed"),
			Duration::ZERO,
		);
		metrics.processed("events", None, Duration::from_millis(1));
		metrics.dropped("notifications", "queue_full", 2);
		metrics.dropped("notifications", "refused", 0);
		metrics.set_connected(true);

		provider.force_flush().unwrap();
		let finished = exporter.get_finished_metrics().unwrap();

		let publish = [
			("messaging.destination.name", "notifications.cancel"),
			("messaging.operation.name", "publish"),
			("messaging.system", "rabbitmq"),
		];
		let mut failed_publish = publish.to_vec();
		failed_publish.insert(0, ("error.type", "rabbitmq_channel_closed"));

		assert_eq!(
			points(&finished, "messaging.client.sent.messages"),
			vec![(attrs(&failed_publish), 1.0), (attrs(&publish), 1.0)]
		);
		assert_eq!(
			points(&finished, "messaging.client.operation.duration").len(),
			2
		);
		assert_eq!(
			points(&finished, "messaging.client.consumed.messages"),
			vec![(
				attrs(&[
					("messaging.destination.name", "events"),
					("messaging.operation.name", "process"),
					("messaging.system", "rabbitmq"),
				]),
				1.0
			)]
		);
		assert_eq!(
			points(&finished, "blokmap.rabbitmq.publisher.dropped"),
			vec![(
				attrs(&[
					("blokmap.rabbitmq.drop.reason", "queue_full"),
					("blokmap.rabbitmq.worker", "notifications"),
				]),
				2.0
			)]
		);
		assert_eq!(
			points(&finished, "blokmap.rabbitmq.connected"),
			vec![(vec![], 1.0)]
		);
	}

	#[test]
	fn the_queue_gauges_follow_the_publishers() {
		let (provider, exporter) = provider();
		let registry = Arc::new(QueueRegistry::default());
		let queue = Arc::new(Queue::new(10));

		register_queue_gauges(&provider.meter("test"), &registry);
		registry.add("notifications", &queue);

		for _ in 0..3 {
			queue
				.push(RMQMessageEnvelope::new(
					OutgoingMessage::new("key", vec![]),
					SpanContext::NONE,
				))
				.unwrap();
		}

		provider.force_flush().unwrap();
		let finished = exporter.get_finished_metrics().unwrap();

		let worker = attrs(&[("blokmap.rabbitmq.worker", "notifications")]);
		assert_eq!(
			points(&finished, "blokmap.rabbitmq.publisher.queued"),
			vec![(worker.clone(), 3.0)]
		);
		assert_eq!(
			points(&finished, "blokmap.rabbitmq.publisher.oldest_age").len(),
			1
		);

		drop(queue);
		exporter.reset();
		provider.force_flush().unwrap();
		let finished = exporter.get_finished_metrics().unwrap();

		let queued = points(&finished, "blokmap.rabbitmq.publisher.queued");
		assert_eq!(queued, vec![]);
	}
}
