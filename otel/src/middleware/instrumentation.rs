use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use axum::http::StatusCode;
use opentelemetry::{KeyValue, StringValue};
use tracing::Span;

use crate::metrics::AxumMetrics;
use crate::middleware::attributes::HttpMetricAttributes;

/// Tracks a request in `http.server.active_requests` for as long as it lives
///
/// The counter is decremented on drop, so a request is accounted for exactly
/// once no matter how it ends: a completed response body, an error from the
/// inner service, or the response future being dropped (e.g. on client
/// disconnect)
#[derive(Debug)]
struct ActiveRequestGuard {
	metrics: Arc<AxumMetrics>,
	labels:  [KeyValue; 2],
}

impl ActiveRequestGuard {
	fn new(metrics: Arc<AxumMetrics>, labels: [KeyValue; 2]) -> Self {
		metrics.active_requests.add(1, &labels);
		Self { metrics, labels }
	}
}

impl Drop for ActiveRequestGuard {
	fn drop(&mut self) { self.metrics.active_requests.add(-1, &self.labels); }
}

#[derive(Debug)]
pub struct PreResponseInstrumentation {
	active:                ActiveRequestGuard,
	attributes:            HttpMetricAttributes,
	req_start:             Instant,
	req_body_size_counter: Arc<AtomicU64>,
}

#[derive(Debug)]
pub struct PostResponseInstrumentation {
	active:                ActiveRequestGuard,
	/// Shared by the duration and body size histograms
	labels:                Vec<KeyValue>,
	req_start:             Instant,
	req_body_size_counter: Arc<AtomicU64>,
	/// The span is kept alive until the response body has been fully sent
	_span:                 Span,

	pub(super) res_body_size: u64,
}

impl PreResponseInstrumentation {
	pub fn new(
		metrics: Arc<AxumMetrics>,
		attributes: HttpMetricAttributes,
		req_start: Instant,
		req_body_size_counter: Arc<AtomicU64>,
	) -> Self {
		let active = ActiveRequestGuard::new(
			metrics,
			attributes.active_request_labels(),
		);

		Self { active, attributes, req_start, req_body_size_counter }
	}

	/// The inner service produced a response with `status`
	///
	/// Metrics are recorded once the returned instrumentation is dropped
	/// (i.e. once the response body is done)
	pub fn complete(
		self,
		status: StatusCode,
		span: Span,
	) -> PostResponseInstrumentation {
		let error_type = status
			.is_server_error()
			.then(|| StringValue::from(status.as_str().to_owned()));
		let labels = self.attributes.response_labels(Some(status), error_type);

		PostResponseInstrumentation {
			active: self.active,
			labels,
			req_start: self.req_start,
			req_body_size_counter: self.req_body_size_counter,
			_span: span,
			res_body_size: 0,
		}
	}

	/// The inner service failed with an error of type `error_type` without
	/// producing a response
	pub fn fail(self, error_type: &'static str) {
		let labels = self
			.attributes
			.response_labels(None, Some(StringValue::from(error_type)));

		let duration = self.req_start.elapsed().as_secs_f64();
		self.active.metrics.request_duration.record(duration, &labels);
	}
}

impl Drop for PostResponseInstrumentation {
	fn drop(&mut self) {
		let metrics = &self.active.metrics;

		let request_duration = self.req_start.elapsed().as_secs_f64();
		metrics.request_duration.record(request_duration, &self.labels);

		let req_body_size = self.req_body_size_counter.load(Ordering::Relaxed);
		metrics.request_size.record(req_body_size, &self.labels);

		metrics.response_size.record(self.res_body_size, &self.labels);
	}
}
