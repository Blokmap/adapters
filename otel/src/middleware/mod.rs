//! Middleware to add OpenTelemetry semconv compliant HTTP server spans and
//! metrics
//!
//! See <https://opentelemetry.io/docs/specs/semconv/http/http-metrics/> &
//! <https://opentelemetry.io/docs/specs/semconv/http/http-spans/#http-server-definitions>
//!
//! Incoming W3C `traceparent` headers are handled according to the
//! configured [`TraceParentPolicy`].
//!
//! The wrapped service's error type must implement [`ErrorType`] so failed
//! requests get a low cardinality `error.type`. Infallible services (such as
//! an axum `Router`) satisfy this through the impl for
//! [`Infallible`](std::convert::Infallible).

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::task::{Context, Poll, ready};
use std::time::Instant;

use axum::extract::Request;
use axum::http::Response;
use error_type::ErrorType;
use http_body::Body;
use opentelemetry_semantic_conventions::trace::{
	ERROR_TYPE,
	EXCEPTION_MESSAGE,
	HTTP_RESPONSE_STATUS_CODE,
};
use pin_project::pin_project;
use tower::{Layer, Service};
use tracing::{Level, Span};

mod attributes;
mod instrumentation;
mod propagation;
mod request;
mod response;

#[cfg(test)]
mod tests;

use attributes::HttpMetricAttributes;
use instrumentation::PreResponseInstrumentation;
pub use propagation::TraceParentPolicy;
use request::InstrumentedRequestBody;
use response::InstrumentedResponseBody;

use crate::metrics::AxumMetrics;

#[derive(Clone, Debug)]
pub struct OtelTraceLayer {
	axum_metrics:         Arc<AxumMetrics>,
	traceparent_policy:   TraceParentPolicy,
	response_traceparent: bool,
}

impl OtelTraceLayer {
	#[must_use]
	pub fn new(axum_metrics_namespace: &'static str) -> Self {
		Self::with_metrics(AxumMetrics::new(axum_metrics_namespace))
	}

	/// Create a layer recording into existing [`AxumMetrics`] instruments
	#[must_use]
	pub fn with_metrics(axum_metrics: AxumMetrics) -> Self {
		Self {
			axum_metrics:         Arc::new(axum_metrics),
			traceparent_policy:   TraceParentPolicy::default(),
			response_traceparent: false,
		}
	}

	/// Set how incoming W3C `traceparent` headers are handled
	///
	/// Defaults to [`TraceParentPolicy::Link`]
	#[must_use]
	pub fn with_traceparent_policy(
		mut self,
		policy: TraceParentPolicy,
	) -> Self {
		self.traceparent_policy = policy;
		self
	}

	/// Add a W3C `traceparent` header identifying the HTTP server span to
	/// every response
	///
	/// Browsers can only read this header if it is listed in the CORS
	/// `Access-Control-Expose-Headers`. Defaults to `false`
	#[must_use]
	pub fn with_response_trace_header(mut self, enabled: bool) -> Self {
		self.response_traceparent = enabled;
		self
	}
}

impl<S> Layer<S> for OtelTraceLayer {
	type Service = OtelTraceService<S>;

	fn layer(&self, inner: S) -> Self::Service {
		OtelTraceService {
			inner,
			metrics: Arc::clone(&self.axum_metrics),
			traceparent_policy: self.traceparent_policy,
			response_traceparent: self.response_traceparent,
		}
	}
}

#[derive(Clone, Debug)]
pub struct OtelTraceService<S> {
	inner:                S,
	metrics:              Arc<AxumMetrics>,
	traceparent_policy:   TraceParentPolicy,
	response_traceparent: bool,
}

impl<S, ReqBody, ResBody> Service<Request<ReqBody>> for OtelTraceService<S>
where
	S: Service<
			Request<InstrumentedRequestBody<ReqBody>>,
			Response = Response<ResBody>,
		>,
	S::Error: ErrorType + std::fmt::Display + 'static,
	ReqBody: Body,
	ResBody: Body,
{
	type Error = S::Error;
	type Future = ResponseFuture<S::Future>;
	type Response = Response<InstrumentedResponseBody<ResBody>>;

	fn poll_ready(
		&mut self,
		cx: &mut Context<'_>,
	) -> Poll<Result<(), Self::Error>> {
		self.inner.poll_ready(cx)
	}

	fn call(&mut self, req: Request<ReqBody>) -> Self::Future {
		let req_start = Instant::now();

		let attributes = HttpMetricAttributes::from(&req);
		let span = attributes.build_span(&req);

		// Must happen before the span is first entered
		propagation::apply_remote_context(
			&span,
			req.headers(),
			self.traceparent_policy,
		);

		let req_body_size_counter = Arc::new(AtomicU64::new(0));
		let req = req.map(|b| {
			InstrumentedRequestBody::new(b, Arc::clone(&req_body_size_counter))
		});

		let instrumentation = PreResponseInstrumentation::new(
			Arc::clone(&self.metrics),
			attributes,
			req_start,
			req_body_size_counter,
		);

		let inner = {
			let _guard = span.enter();
			self.inner.call(req)
		};

		ResponseFuture {
			inner,
			span,
			inst: Some(instrumentation),
			response_traceparent: self.response_traceparent,
		}
	}
}

#[pin_project]
pub struct ResponseFuture<F> {
	#[pin]
	inner:                F,
	span:                 Span,
	inst:                 Option<PreResponseInstrumentation>,
	response_traceparent: bool,
}

impl<F, E, ResBody> Future for ResponseFuture<F>
where
	F: Future<Output = Result<Response<ResBody>, E>>,
	ResBody: Body,
	E: ErrorType + std::fmt::Display + 'static,
{
	type Output = Result<Response<InstrumentedResponseBody<ResBody>>, E>;

	fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
		let this = self.project();

		let res_result = {
			let _guard = this.span.enter();
			ready!(this.inner.poll(cx))
		};

		let inst =
			this.inst.take().expect("ResponseFuture polled after completion");

		let mut res = match res_result {
			Ok(res) => res,
			Err(err) => {
				// `ErrorType` yields a static, low cardinality name as
				// required for `error.type`
				let error_type = err.error_type();
				this.span.record(ERROR_TYPE, error_type);
				this.span.record("otel.status_code", "error");

				// See <https://opentelemetry.io/docs/specs/semconv/http/http-exceptions/#http-server-request-exception>
				this.span.in_scope(|| {
					event!(
						name: "http.server.request.exception",
						Level::ERROR,
						{EXCEPTION_MESSAGE} = %err,
					);
				});

				inst.fail(error_type);
				return Poll::Ready(Err(err));
			},
		};

		let status = res.status();
		// Signed, as `tracing_opentelemetry` turns unsigned numbers into text
		this.span.record(HTTP_RESPONSE_STATUS_CODE, i64::from(status.as_u16()));
		if status.is_server_error() {
			this.span.record(ERROR_TYPE, status.as_str());
			this.span.record("otel.status_code", "error");
		}

		if *this.response_traceparent {
			propagation::inject_span_context(this.span, res.headers_mut());
		}

		// Move the span into the body instrumentation so it stays alive until
		// the response body is done
		let span = std::mem::replace(this.span, Span::none());
		let completed_inst = inst.complete(status, span);

		Poll::Ready(Ok(
			res.map(|b| InstrumentedResponseBody::new(b, completed_inst))
		))
	}
}
