//! Outbox metrics
//!
//! The number to watch is the age of the oldest pending event: it grows
//! when events are not published, eg. while the `events` exchange is
//! missing or RabbitMQ is down.

use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use jiff::Timestamp;
use opentelemetry::metrics::{Counter, Meter};
use opentelemetry::{KeyValue, global};
use opentelemetry_semantic_conventions::attribute::CLOUDEVENTS_EVENT_TYPE;

use super::queries::OutboxStats;

const METER_NAME: &str = "blokmap.metrics.outbox";

pub(crate) struct OutboxMetrics {
	published: Counter<u64>,
}

/// The outbox instruments
///
/// Created on first use, which must come after the global meter provider is
/// set up or they will be no-ops
pub(crate) static METRICS: LazyLock<OutboxMetrics> =
	LazyLock::new(|| OutboxMetrics::new(&global::meter(METER_NAME)));

impl OutboxMetrics {
	pub(crate) fn new(meter: &Meter) -> Self {
		let published = meter
			.u64_counter("blokmap.outbox.published")
			.with_description("Events published from the outbox")
			.with_unit("{event}")
			.build();

		Self { published }
	}

	/// Count the published events, by type
	pub(crate) fn record_published<'t>(
		&self,
		types: impl IntoIterator<Item = &'t str>,
	) {
		for ty in types {
			self.published.add(
				1,
				&[KeyValue::new(CLOUDEVENTS_EVENT_TYPE, ty.to_owned())],
			);
		}
	}
}

/// What the observable gauges report, refreshed every poll
#[derive(Debug, Default)]
pub(crate) struct GaugeState {
	stats: Mutex<Option<OutboxStats>>,
}

impl GaugeState {
	pub(crate) fn set(&self, stats: OutboxStats) {
		*self.stats.lock().unwrap_or_else(PoisonError::into_inner) =
			Some(stats);
	}

	/// The stats of the last poll, [`None`] before the first
	pub(crate) fn get(&self) -> Option<OutboxStats> {
		*self.stats.lock().unwrap_or_else(PoisonError::into_inner)
	}
}

/// How long the oldest pending event has waited, in seconds: 0 when none is
/// pending
fn oldest_pending_age(stats: OutboxStats, now: Timestamp) -> f64 {
	stats.oldest_occurred_at.map_or(0.0, |occurred_at| {
		now.duration_since(occurred_at).as_secs_f64().max(0.0)
	})
}

/// Register the observable `blokmap.outbox.oldest_pending.age`,
/// `blokmap.outbox.pending` and `blokmap.outbox.failed` gauges. They report
/// nothing before the first poll.
pub(crate) fn register_gauges(meter: &Meter, gauges: &Arc<GaugeState>) {
	let age_state = gauges.clone();
	meter
		.f64_observable_gauge("blokmap.outbox.oldest_pending.age")
		.with_description(
			"How long the oldest event waiting to be published has waited",
		)
		.with_unit("s")
		.with_callback(move |observer| {
			if let Some(stats) = age_state.get() {
				observer
					.observe(oldest_pending_age(stats, Timestamp::now()), &[]);
			}
		})
		.build();

	let pending_state = gauges.clone();
	meter
		.u64_observable_gauge("blokmap.outbox.pending")
		.with_description(
			"Events waiting to be published, also those waiting to be tried \
			 again",
		)
		.with_unit("{event}")
		.with_callback(move |observer| {
			if let Some(stats) = pending_state.get() {
				observer.observe(stats.pending, &[]);
			}
		})
		.build();

	let failed_state = gauges.clone();
	meter
		.u64_observable_gauge("blokmap.outbox.failed")
		.with_description(
			"Events the broker refused too often, which are no longer tried",
		)
		.with_unit("{event}")
		.with_callback(move |observer| {
			if let Some(stats) = failed_state.get() {
				observer.observe(stats.failed, &[]);
			}
		})
		.build();
}

/// Register the gauges on the global meter provider
pub(crate) fn register_global_gauges(gauges: &Arc<GaugeState>) {
	register_gauges(&global::meter(METER_NAME), gauges);
}

#[cfg(test)]
mod tests {
	use opentelemetry::metrics::MeterProvider;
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

	fn provider() -> (SdkMeterProvider, InMemoryMetricExporter) {
		let exporter = InMemoryMetricExporter::default();
		let reader = PeriodicReader::builder(exporter.clone()).build();
		let provider = SdkMeterProvider::builder().with_reader(reader).build();

		(provider, exporter)
	}

	fn at(second: i64) -> Timestamp { Timestamp::from_second(second).unwrap() }

	/// The attributes of a data point, as `key=value`
	fn attributes<'a>(
		attributes: impl Iterator<Item = &'a KeyValue>,
	) -> Vec<String> {
		attributes.map(|kv| format!("{}={}", kv.key, kv.value)).collect()
	}

	/// The data points of a metric as `(attributes, value)`, from the last
	/// export
	#[allow(clippy::cast_precision_loss)]
	fn points(
		resource_metrics: &[ResourceMetrics],
		name: &str,
	) -> Vec<(Vec<String>, f64)> {
		let mut points: Vec<(Vec<String>, f64)> = vec![];

		let metrics = resource_metrics
			.iter()
			.rev()
			.take(1)
			.flat_map(ResourceMetrics::scope_metrics)
			.flat_map(ScopeMetrics::metrics)
			.filter(|metric| metric.name() == name);

		for metric in metrics {
			match metric.data() {
				AggregatedMetrics::U64(MetricData::Sum(sum)) => {
					points.extend(sum.data_points().map(|point| {
						(attributes(point.attributes()), point.value() as f64)
					}));
				},
				AggregatedMetrics::U64(MetricData::Gauge(gauge)) => {
					points.extend(gauge.data_points().map(|point| {
						(attributes(point.attributes()), point.value() as f64)
					}));
				},
				AggregatedMetrics::F64(MetricData::Gauge(gauge)) => {
					points.extend(gauge.data_points().map(|point| {
						(attributes(point.attributes()), point.value())
					}));
				},
				_ => {},
			}
		}

		points.sort_by(|a, b| a.0.cmp(&b.0));

		points
	}

	#[test]
	fn the_age_grows_from_the_oldest_pending_event() {
		let stats = OutboxStats {
			pending:            3,
			oldest_occurred_at: Some(at(100)),
			failed:             0,
		};

		assert!((oldest_pending_age(stats, at(130)) - 30.0).abs() < 1e-9);

		// Nothing pending is no wait, nor is a clock that runs behind
		assert!(
			oldest_pending_age(OutboxStats::default(), at(130)).abs() < 1e-9
		);
		assert!(oldest_pending_age(stats, at(90)).abs() < 1e-9);
	}

	#[test]
	fn gauges_report_nothing_before_the_first_poll() {
		let (provider, exporter) = provider();
		let state = Arc::new(GaugeState::default());
		register_gauges(&provider.meter("test"), &state);

		provider.force_flush().unwrap();
		let resource_metrics = exporter.get_finished_metrics().unwrap();
		assert_eq!(points(&resource_metrics, "blokmap.outbox.pending"), []);

		state.set(OutboxStats {
			pending:            7,
			oldest_occurred_at: None,
			failed:             2,
		});

		provider.force_flush().unwrap();
		let resource_metrics = exporter.get_finished_metrics().unwrap();

		assert_eq!(
			points(&resource_metrics, "blokmap.outbox.pending"),
			[(vec![], 7.0)]
		);
		assert_eq!(
			points(&resource_metrics, "blokmap.outbox.failed"),
			[(vec![], 2.0)]
		);
		assert_eq!(
			points(&resource_metrics, "blokmap.outbox.oldest_pending.age"),
			[(vec![], 0.0)]
		);
	}

	#[test]
	fn published_events_are_counted_by_type() {
		let (provider, exporter) = provider();
		let metrics = OutboxMetrics::new(&provider.meter("test"));

		metrics.record_published([
			"com.blokmap.reservation.created",
			"com.blokmap.reservation.created",
			"com.blokmap.reservation.deleted",
		]);

		provider.force_flush().unwrap();
		let resource_metrics = exporter.get_finished_metrics().unwrap();

		assert_eq!(
			points(&resource_metrics, "blokmap.outbox.published"),
			[
				(
					vec![format!(
						"{CLOUDEVENTS_EVENT_TYPE}=com.blokmap.reservation.\
						 created"
					)],
					2.0
				),
				(
					vec![format!(
						"{CLOUDEVENTS_EVENT_TYPE}=com.blokmap.reservation.\
						 deleted"
					)],
					1.0
				),
			]
		);
	}
}
