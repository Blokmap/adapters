#![allow(clippy::assert_is_empty)]

use std::convert::Infallible;
use std::future::Future;

use axum::body::Body;
use axum::http::{Request, Response, StatusCode};
use opentelemetry::metrics::MeterProvider as _;
use opentelemetry::trace::{SpanId, TraceId, TracerProvider as _};
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{
	InMemoryMetricExporter,
	PeriodicReader,
	SdkMeterProvider,
};
use opentelemetry_sdk::trace::{
	InMemorySpanExporter,
	SdkTracerProvider,
	SpanData,
};
use opentelemetry_semantic_conventions::metric::{
	HTTP_SERVER_ACTIVE_REQUESTS,
	HTTP_SERVER_REQUEST_DURATION,
};
use opentelemetry_semantic_conventions::trace::ERROR_TYPE;
use tower::{Layer, Service, ServiceExt, service_fn};
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::layer::SubscriberExt;

use super::request::InstrumentedRequestBody;
use super::{OtelTraceLayer, TraceParentPolicy};
use crate::metrics::AxumMetrics;

const REMOTE_TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const REMOTE_SPAN_ID: &str = "00f067aa0ba902b7";
const REMOTE_TRACEPARENT: &str =
	"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

type TestRequest = Request<InstrumentedRequestBody<Body>>;

struct Harness {
	spans:          InMemorySpanExporter,
	metrics:        InMemoryMetricExporter,
	meter_provider: SdkMeterProvider,
	_guard:         DefaultGuard,
}

impl Harness {
	fn new() -> Self {
		let spans = InMemorySpanExporter::default();
		let tracer_provider = SdkTracerProvider::builder()
			.with_simple_exporter(spans.clone())
			.build();
		let subscriber = tracing_subscriber::registry().with(
			tracing_opentelemetry::layer()
				.with_tracer(tracer_provider.tracer("test")),
		);

		let metrics = InMemoryMetricExporter::default();
		let meter_provider = SdkMeterProvider::builder()
			.with_reader(PeriodicReader::builder(metrics.clone()).build())
			.build();

		Self {
			spans,
			metrics,
			meter_provider,
			_guard: tracing::subscriber::set_default(subscriber),
		}
	}

	fn layer(&self) -> OtelTraceLayer {
		OtelTraceLayer::with_metrics(AxumMetrics::from_meter(
			&self.meter_provider.meter("test"),
		))
	}

	fn only_span(&self) -> SpanData {
		let mut spans = self.spans.get_finished_spans().unwrap();
		assert_eq!(spans.len(), 1, "expected exactly one span");
		spans.remove(0)
	}

	/// Flush the meter provider and return the data points of the `i64` sum
	/// or `f64` histogram called `name` as (attributes, value/count)
	fn data_points(&self, name: &str) -> Vec<(Vec<(String, String)>, i64)> {
		self.meter_provider.force_flush().unwrap();

		let mut points = Vec::new();
		let resource_metrics = self.metrics.get_finished_metrics().unwrap();
		let Some(last) = resource_metrics.last() else { return points };

		for metric in last
			.scope_metrics()
			.flat_map(opentelemetry_sdk::metrics::data::ScopeMetrics::metrics)
			.filter(|m| m.name() == name)
		{
			match metric.data() {
				AggregatedMetrics::I64(MetricData::Sum(sum)) => {
					for dp in sum.data_points() {
						points.push((attrs(dp.attributes()), dp.value()));
					}
				},
				AggregatedMetrics::F64(MetricData::Histogram(hist)) => {
					for dp in hist.data_points() {
						#[allow(clippy::cast_possible_wrap)]
						points
							.push((attrs(dp.attributes()), dp.count() as i64));
					}
				},
				other => panic!("unexpected data for {name}: {other:?}"),
			}
		}

		points
	}
}

fn attrs<'a>(
	kvs: impl Iterator<Item = &'a opentelemetry::KeyValue>,
) -> Vec<(String, String)> {
	let mut attrs: Vec<_> =
		kvs.map(|kv| (kv.key.to_string(), kv.value.to_string())).collect();
	attrs.sort();
	attrs
}

fn respond_with(
	status: StatusCode,
) -> impl Service<
	TestRequest,
	Response = Response<Body>,
	Error = Infallible,
	Future = impl Future<Output = Result<Response<Body>, Infallible>>,
> + Clone {
	service_fn(move |_req: TestRequest| {
		async move {
			Ok(Response::builder().status(status).body(Body::empty()).unwrap())
		}
	})
}

fn request(traceparent: Option<&str>) -> Request<Body> {
	let mut builder = Request::builder().uri("/test");
	if let Some(traceparent) = traceparent {
		builder = builder.header("traceparent", traceparent);
	}
	builder.body(Body::empty()).unwrap()
}

async fn send(
	layer: OtelTraceLayer,
	status: StatusCode,
	req: Request<Body>,
) -> Response<Body> {
	let res = layer.layer(respond_with(status)).oneshot(req).await.unwrap();
	// Drop the instrumented body, ending the span and recording the metrics
	res.map(|_| Body::empty())
}

#[tokio::test]
async fn link_policy_starts_new_trace_with_link() {
	let h = Harness::new();
	send(h.layer(), StatusCode::OK, request(Some(REMOTE_TRACEPARENT))).await;

	let span = h.only_span();
	let remote_trace = TraceId::from_hex(REMOTE_TRACE_ID).unwrap();

	assert_ne!(span.span_context.trace_id(), remote_trace);
	assert_eq!(span.parent_span_id, SpanId::INVALID);
	assert_eq!(span.links.links.len(), 1);
	assert_eq!(span.links.links[0].span_context.trace_id(), remote_trace);
	assert_eq!(
		span.links.links[0].span_context.span_id(),
		SpanId::from_hex(REMOTE_SPAN_ID).unwrap()
	);
}

#[tokio::test]
async fn parent_policy_joins_remote_trace() {
	let h = Harness::new();
	let layer = h.layer().with_traceparent_policy(TraceParentPolicy::Parent);
	send(layer, StatusCode::OK, request(Some(REMOTE_TRACEPARENT))).await;

	let span = h.only_span();

	assert_eq!(
		span.span_context.trace_id(),
		TraceId::from_hex(REMOTE_TRACE_ID).unwrap()
	);
	assert_eq!(span.parent_span_id, SpanId::from_hex(REMOTE_SPAN_ID).unwrap());
	assert!(span.parent_span_is_remote);
	assert!(span.links.links.is_empty());
}

#[tokio::test]
async fn ignore_policy_ignores_remote_context() {
	let h = Harness::new();
	let layer = h.layer().with_traceparent_policy(TraceParentPolicy::Ignore);
	send(layer, StatusCode::OK, request(Some(REMOTE_TRACEPARENT))).await;

	let span = h.only_span();

	assert_ne!(
		span.span_context.trace_id(),
		TraceId::from_hex(REMOTE_TRACE_ID).unwrap()
	);
	assert_eq!(span.parent_span_id, SpanId::INVALID);
	assert!(span.links.links.is_empty());
}

#[tokio::test]
async fn invalid_or_missing_traceparent_is_ignored() {
	for traceparent in [None, Some("garbage"), Some("00-00-00-00")] {
		let h = Harness::new();
		let layer =
			h.layer().with_traceparent_policy(TraceParentPolicy::Parent);
		send(layer, StatusCode::OK, request(traceparent)).await;

		let span = h.only_span();
		assert_eq!(span.parent_span_id, SpanId::INVALID);
		assert!(span.links.links.is_empty());
	}
}

#[tokio::test]
async fn response_trace_header_is_opt_in() {
	let h = Harness::new();
	let res = send(h.layer(), StatusCode::OK, request(None)).await;
	assert!(res.headers().get("traceparent").is_none());

	let h = Harness::new();
	let layer = h.layer().with_response_trace_header(true);
	let res = send(layer, StatusCode::OK, request(None)).await;

	let span = h.only_span();
	let traceparent = res.headers()["traceparent"].to_str().unwrap();
	assert_eq!(
		traceparent,
		format!(
			"00-{}-{}-01",
			span.span_context.trace_id(),
			span.span_context.span_id()
		)
	);
}

#[tokio::test]
async fn error_type_is_only_set_for_server_errors() {
	let h = Harness::new();
	send(h.layer(), StatusCode::OK, request(None)).await;
	let ok_span = h.only_span();
	assert!(!ok_span.attributes.iter().any(|kv| kv.key.as_str() == ERROR_TYPE));

	h.spans.reset();
	send(h.layer(), StatusCode::INTERNAL_SERVER_ERROR, request(None)).await;
	let err_span = h.only_span();
	let error_type = err_span
		.attributes
		.iter()
		.find(|kv| kv.key.as_str() == ERROR_TYPE)
		.map(|kv| kv.value.to_string());
	assert_eq!(error_type.as_deref(), Some("500"));

	let durations = h.data_points(HTTP_SERVER_REQUEST_DURATION);
	assert_eq!(durations.len(), 2);
	let with_error_type: Vec<_> = durations
		.iter()
		.filter_map(|(attrs, _)| attrs.iter().find(|(k, _)| k == ERROR_TYPE))
		.collect();
	assert_eq!(with_error_type, [&(ERROR_TYPE.to_owned(), "500".to_owned())]);
}

#[tokio::test]
async fn active_requests_are_released_when_future_is_dropped() {
	let h = Harness::new();
	let mut svc = h.layer().layer(service_fn(|_req: TestRequest| {
		std::future::pending::<Result<Response<Body>, Infallible>>()
	}));

	let fut = svc.ready().await.unwrap().call(request(None));
	let active = h.data_points(HTTP_SERVER_ACTIVE_REQUESTS);
	assert_eq!(active.iter().map(|(_, v)| v).sum::<i64>(), 1);

	drop(fut);
	let active = h.data_points(HTTP_SERVER_ACTIVE_REQUESTS);
	assert_eq!(active.iter().map(|(_, v)| v).sum::<i64>(), 0);

	// A cancelled request is not a completed request
	assert!(h.data_points(HTTP_SERVER_REQUEST_DURATION).is_empty());
}

#[tokio::test]
async fn active_requests_are_released_after_response() {
	let h = Harness::new();
	send(h.layer(), StatusCode::OK, request(None)).await;

	let active = h.data_points(HTTP_SERVER_ACTIVE_REQUESTS);
	assert_eq!(active.len(), 1);
	assert_eq!(active[0].1, 0);
	assert_eq!(
		active[0].0,
		[
			("http.request.method".to_owned(), "GET".to_owned()),
			("url.scheme".to_owned(), "http".to_owned()),
		]
	);
}

#[tokio::test]
async fn works_as_axum_router_layer() {
	use axum::Router;
	use axum::routing::get;
	use opentelemetry_semantic_conventions::trace::HTTP_ROUTE;

	let h = Harness::new();
	let router = Router::new()
		.route("/items/{id}", get(|| async { "ok" }))
		.layer(tower::ServiceBuilder::new().layer(h.layer()));

	let req = Request::builder().uri("/items/42").body(Body::empty()).unwrap();
	let res = router.oneshot(req).await.unwrap();
	assert_eq!(res.status(), StatusCode::OK);
	drop(res);

	let span = h.only_span();
	assert_eq!(span.name, "GET /items/{id}");
	let route = span
		.attributes
		.iter()
		.find(|kv| kv.key.as_str() == HTTP_ROUTE)
		.map(|kv| kv.value.to_string());
	assert_eq!(route.as_deref(), Some("/items/{id}"));
}

#[derive(Debug, error_type::ErrorType)]
enum HandlerError {
	DatabaseUnavailable,
}

impl std::fmt::Display for HandlerError {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str("the database is unavailable")
	}
}

#[tokio::test]
async fn service_errors_record_their_error_type() {
	let h = Harness::new();
	let svc = h.layer().layer(service_fn(|_req: TestRequest| {
		async { Err::<Response<Body>, _>(HandlerError::DatabaseUnavailable) }
	}));

	assert!(svc.oneshot(request(None)).await.is_err());

	let span = h.only_span();
	let error_type = span
		.attributes
		.iter()
		.find(|kv| kv.key.as_str() == ERROR_TYPE)
		.map(|kv| kv.value.to_string());
	assert_eq!(error_type.as_deref(), Some("database_unavailable"));

	let durations = h.data_points(HTTP_SERVER_REQUEST_DURATION);
	assert_eq!(durations.len(), 1);
	assert!(
		durations[0].0.contains(&(
			ERROR_TYPE.to_owned(),
			"database_unavailable".to_owned()
		))
	);

	// The active request is released on the error path as well
	let active = h.data_points(HTTP_SERVER_ACTIVE_REQUESTS);
	assert_eq!(active.iter().map(|(_, v)| v).sum::<i64>(), 0);
}
