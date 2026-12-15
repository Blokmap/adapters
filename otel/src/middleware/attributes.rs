use std::fmt::{self, Display, Formatter};
use std::sync::Arc;

use axum::extract::MatchedPath;
use axum::http::header::{HOST, USER_AGENT};
use axum::http::{HeaderMap, Request, StatusCode, Version};
use opentelemetry::{KeyValue, StringValue, Value};
use opentelemetry_semantic_conventions::trace::{
	CLIENT_ADDRESS,
	ERROR_TYPE,
	HTTP_REQUEST_METHOD,
	HTTP_REQUEST_METHOD_ORIGINAL,
	HTTP_RESPONSE_STATUS_CODE,
	HTTP_ROUTE,
	NETWORK_PROTOCOL_NAME,
	NETWORK_PROTOCOL_VERSION,
	SERVER_ADDRESS,
	SERVER_PORT,
	URL_PATH,
	URL_QUERY,
	URL_SCHEME,
	USER_AGENT_ORIGINAL,
};
use tracing::field::Empty;
use tracing::{Level, Span};

/// Value of `http.request.method` for methods not known to semconv
const OTHER_METHOD: &str = "_OTHER";

/// Value of `error.type` when the inner service failed without producing a
/// response
pub const OTHER_ERROR: &str = "_OTHER";

/// The low cardinality attributes of an HTTP server request that are used as
/// metric labels
///
/// High cardinality attributes (path, query, client, user agent, ...) are only
/// recorded on the span and are never stored here.
///
/// `server.address` and `server.port` are Opt-In for the HTTP server metrics
/// and are taken from client controlled headers, so they are deliberately not
/// used as metric labels
#[derive(Debug, Clone)]
pub struct HttpMetricAttributes {
	http_request_method: &'static str,
	url_scheme:          &'static str,
	http_route:          Option<Arc<str>>,
}

impl<B> From<&Request<B>> for HttpMetricAttributes {
	fn from(request: &Request<B>) -> Self {
		let http_route = request
			.extensions()
			.get::<MatchedPath>()
			.map(|p| Arc::from(p.as_str()));

		Self {
			http_request_method: known_method(request.method().as_str()),
			url_scheme: url_scheme(request),
			http_route,
		}
	}
}

impl HttpMetricAttributes {
	/// See <https://opentelemetry.io/docs/specs/semconv/http/http-metrics/#metric-httpserveractive_requests>
	#[must_use]
	pub fn active_request_labels(&self) -> [KeyValue; 2] {
		[
			KeyValue::new(HTTP_REQUEST_METHOD, self.http_request_method),
			KeyValue::new(URL_SCHEME, self.url_scheme),
		]
	}

	/// Labels shared by `http.server.request.duration`,
	/// `http.server.request.body.size` and `http.server.response.body.size`
	///
	/// See <https://opentelemetry.io/docs/specs/semconv/http/http-metrics/#metric-httpserverrequestduration>
	#[must_use]
	pub fn response_labels(
		&self,
		status: Option<StatusCode>,
		error_type: Option<StringValue>,
	) -> Vec<KeyValue> {
		let mut kv = Vec::with_capacity(5);

		kv.extend(self.active_request_labels());

		if let Some(route) = &self.http_route {
			kv.push(KeyValue::new(
				HTTP_ROUTE,
				Value::String(StringValue::from(Arc::clone(route))),
			));
		}
		if let Some(status) = status {
			kv.push(KeyValue::new(
				HTTP_RESPONSE_STATUS_CODE,
				i64::from(status.as_u16()),
			));
		}
		if let Some(error_type) = error_type {
			kv.push(KeyValue::new(ERROR_TYPE, Value::String(error_type)));
		}

		kv
	}

	/// Build the HTTP server span for `request`
	///
	/// All span attributes are recorded on creation, borrowing from the
	/// request where possible
	pub fn build_span<B>(&self, request: &Request<B>) -> Span {
		let uri = request.uri();
		let headers = request.headers();

		let route = self.http_route.as_deref();

		let host_header = header_str(headers, &HOST).map(split_host_port);
		let server_address = uri.host().or(host_header.map(|(host, _)| host));
		let server_port = uri.port_u16().or(host_header.and_then(|(_, p)| p));

		let client_address = header_str(headers, "x-forwarded-for")
			.and_then(|s| s.split(',').next())
			.or_else(|| header_str(headers, "x-real-ip"))
			.map(str::trim);

		let method_original = (self.http_request_method == OTHER_METHOD)
			.then(|| request.method().as_str());

		tracing::span!(
			target: "blokmap::http",
			Level::INFO,
			"http.request",
			otel.name = %SpanName(self.http_request_method, route),
			otel.kind = "server",
			otel.status_code = Empty,
			{HTTP_REQUEST_METHOD} = self.http_request_method,
			{HTTP_REQUEST_METHOD_ORIGINAL} = method_original,
			{HTTP_ROUTE} = route,
			{HTTP_RESPONSE_STATUS_CODE} = Empty,
			{URL_SCHEME} = self.url_scheme,
			{URL_PATH} = uri.path(),
			{URL_QUERY} = uri.query(),
			{NETWORK_PROTOCOL_NAME} = "http",
			{NETWORK_PROTOCOL_VERSION} = http_version(request.version()),
			{ERROR_TYPE} = Empty,
			{SERVER_ADDRESS} = server_address,
			{SERVER_PORT} = server_port,
			{CLIENT_ADDRESS} = client_address,
			{USER_AGENT_ORIGINAL} = header_str(headers, &USER_AGENT),
		)
	}
}

/// `{method} {route}`, or just `{method}` if there is no matched route
///
/// Formatted lazily by the subscriber, so no string is built for disabled
/// spans
///
/// See <https://opentelemetry.io/docs/specs/semconv/http/http-spans/#name>
struct SpanName<'a>(&'static str, Option<&'a str>);

impl Display for SpanName<'_> {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self.1 {
			Some(route) => write!(f, "{} {route}", self.0),
			None => f.write_str(self.0),
		}
	}
}

/// Map a request method onto the set of methods known to semconv, returning
/// `_OTHER` for anything else
///
/// See <https://opentelemetry.io/docs/specs/semconv/registry/attributes/http/#http-request-method>
fn known_method(method: &str) -> &'static str {
	match method {
		"CONNECT" => "CONNECT",
		"DELETE" => "DELETE",
		"GET" => "GET",
		"HEAD" => "HEAD",
		"OPTIONS" => "OPTIONS",
		"PATCH" => "PATCH",
		"POST" => "POST",
		"PUT" => "PUT",
		"TRACE" => "TRACE",
		_ => OTHER_METHOD,
	}
}

/// Determine the request scheme, normalised to `http` or `https` to keep the
/// metric label cardinality bounded
fn url_scheme<B>(request: &Request<B>) -> &'static str {
	let scheme = header_str(request.headers(), "x-forwarded-proto")
		.or(request.uri().scheme_str());

	match scheme {
		Some(s) if s.eq_ignore_ascii_case("https") => "https",
		_ => "http",
	}
}

fn http_version(version: Version) -> Option<&'static str> {
	match version {
		Version::HTTP_09 => Some("0.9"),
		Version::HTTP_10 => Some("1.0"),
		Version::HTTP_11 => Some("1.1"),
		Version::HTTP_2 => Some("2"),
		Version::HTTP_3 => Some("3"),
		_ => None,
	}
}

fn header_str<K>(headers: &HeaderMap, key: K) -> Option<&str>
where
	K: axum::http::header::AsHeaderName,
{
	headers.get(key).and_then(|v| v.to_str().ok())
}

/// Split a `Host` header value into its host and (optional) port without
/// allocating
///
/// IPv6 hosts are returned without their surrounding brackets
fn split_host_port(authority: &str) -> (&str, Option<u16>) {
	if let Some(rest) = authority.strip_prefix('[') {
		return match rest.split_once(']') {
			Some((host, after)) => {
				(host, after.strip_prefix(':').and_then(|p| p.parse().ok()))
			},
			None => (authority, None),
		};
	}

	match authority.rsplit_once(':') {
		Some((host, port)) => {
			match port.parse() {
				Ok(port) => (host, Some(port)),
				Err(_) => (authority, None),
			}
		},
		None => (authority, None),
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn splits_host_and_port() {
		assert_eq!(split_host_port("example.com"), ("example.com", None));
		assert_eq!(
			split_host_port("example.com:8080"),
			("example.com", Some(8080))
		);
		assert_eq!(split_host_port("[::1]:443"), ("::1", Some(443)));
		assert_eq!(split_host_port("[::1]"), ("::1", None));
		assert_eq!(
			split_host_port("example.com:abc"),
			("example.com:abc", None)
		);
	}

	#[test]
	fn maps_unknown_methods_to_other() {
		assert_eq!(known_method("GET"), "GET");
		assert_eq!(known_method("PROPFIND"), OTHER_METHOD);
	}
}
