//! W3C Trace Context (`traceparent`/`tracestate`) propagation for the HTTP
//! server span
//!
//! See <https://www.w3.org/TR/trace-context/>

use axum::http::HeaderMap;
use axum::http::header::HeaderName;
use opentelemetry::propagation::TextMapPropagator;
use opentelemetry::trace::TraceContextExt;
use opentelemetry_http::{HeaderExtractor, HeaderInjector};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use tracing::Span;
use tracing_opentelemetry::{OpenTelemetrySpanExt, SetParentError};

const TARGET: &str = crate::build_target!("http", "propagation");

const TRACEPARENT: HeaderName = HeaderName::from_static("traceparent");

/// How the middleware treats an incoming W3C `traceparent` header
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TraceParentPolicy {
	/// The server span becomes a child of the incoming trace context
	///
	/// Only use this for trusted callers: the caller controls the trace ID
	/// and, with a parent-based sampler, whether the request is sampled at
	/// all
	Parent,
	/// The server span starts a new trace and links to the incoming trace
	/// context
	///
	/// This is the OpenTelemetry recommendation for untrusted callers
	#[default]
	Link,
	/// Incoming trace context is ignored
	Ignore,
}

/// Apply the trace context found in `headers` (if any) to `span` according to
/// `policy`
///
/// Must be called before `span` is first entered, as the parent of an
/// OpenTelemetry span cannot be changed once it has started
pub(super) fn apply_remote_context(
	span: &Span,
	headers: &HeaderMap,
	policy: TraceParentPolicy,
) {
	if policy == TraceParentPolicy::Ignore
		|| span.is_disabled()
		|| !headers.contains_key(TRACEPARENT)
	{
		return;
	}

	let remote_cx =
		TraceContextPropagator::new().extract(&HeaderExtractor(headers));
	let remote_span_cx = remote_cx.span().span_context().clone();

	if !remote_span_cx.is_valid() {
		return;
	}

	match policy {
		TraceParentPolicy::Parent => {
			match span.set_parent(remote_cx) {
				Ok(()) | Err(SetParentError::SpanDisabled) => {},
				Err(e) => {
					debug!(
						target: TARGET,
						error = %e,
						"failed to set remote parent on HTTP server span"
					);
				},
			}
		},
		TraceParentPolicy::Link => span.add_link(remote_span_cx),
		TraceParentPolicy::Ignore => {},
	}
}

/// Inject the trace context of `span` into `headers` as a W3C `traceparent`
/// (and `tracestate`, if present)
pub(super) fn inject_span_context(span: &Span, headers: &mut HeaderMap) {
	if span.is_disabled() {
		return;
	}

	let cx = span.context();
	TraceContextPropagator::new()
		.inject_context(&cx, &mut HeaderInjector(headers));
}
