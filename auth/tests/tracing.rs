#![cfg(feature = "client")]

use axum::Router;
use axum::http::HeaderMap;
use axum::routing::get;
use blokmap_auth::client::HttpClient;
use opentelemetry::global;
use opentelemetry::trace::{TraceContextExt, TracerProvider};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tokio::net::TcpListener;
use tracing::{Instrument, info_span};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::layer::SubscriberExt;
use url::Url;

/// Answers with the `traceparent` it got
async fn echo(headers: HeaderMap) -> String {
	headers
		.get("traceparent")
		.map_or_default(|value| value.to_str().unwrap().to_owned())
}

#[tokio::test]
async fn requests_continue_the_trace_they_are_made_in() {
	global::set_text_map_propagator(TraceContextPropagator::new());

	let provider = SdkTracerProvider::builder().build();
	let subscriber = tracing_subscriber::registry().with(
		tracing_opentelemetry::layer().with_tracer(provider.tracer("test")),
	);
	let _subscriber = tracing::subscriber::set_default(subscriber);

	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = listener.local_addr().unwrap();
	let app = Router::new().route("/echo", get(echo));
	let server = tokio::spawn(async move {
		axum::serve(listener, app).await.unwrap();
	});

	let base = Url::parse(&format!("http://{address}")).unwrap();
	let client = HttpClient::new(base);
	let echoed =
		async || client.get("echo").await.unwrap().text().await.unwrap();

	let span = info_span!("request");
	let traceparent = echoed().instrument(span.clone()).await;

	let context = span.context();
	let context = context.span().span_context().clone();
	assert_eq!(
		traceparent,
		format!("00-{}-{}-01", context.trace_id(), context.span_id()),
	);

	// Outside of any trace there is none to continue
	assert_eq!(echoed().await, "");

	server.abort();
	let _ = server.await;
}
