use std::time::Duration;

use opentelemetry::trace::TracerProvider;
use opentelemetry::{KeyValue, global};
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_otlp::tonic_types::metadata::MetadataMap;
use opentelemetry_otlp::{
	LogExporter,
	MetricExporter,
	Protocol,
	SpanExporter,
	WithExportConfig,
	WithTonicConfig,
};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::logs::SdkLoggerProvider;
use opentelemetry_sdk::metrics::{
	PeriodicReader,
	SdkMeterProvider,
	Temporality,
};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::SdkTracerProvider;
use opentelemetry_semantic_conventions::SCHEMA_URL;
use opentelemetry_semantic_conventions::attribute::SERVICE_NAMESPACE;
use opentelemetry_semantic_conventions::resource::{
	DEPLOYMENT_ENVIRONMENT_NAME,
	SERVICE_INSTANCE_ID,
	SERVICE_VERSION,
};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer};
use uuid::Uuid;

/// Output format of the local (stdout) log layer
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LogFormat {
	/// Multi-line, human readable output. Slowest, intended for development
	#[default]
	Pretty,
	/// Single-line, human readable output
	Compact,
	/// Newline-delimited JSON
	Json,
}

#[derive(Clone, Debug)]
pub struct TelemetryConfig {
	pub log_filter:        EnvFilter,
	pub log_format:        LogFormat,
	pub service_name:      String,
	pub service_namespace: String,
	pub service_version:   Option<String>,
	pub environment:       String,
	pub otlp_url:          String,
	pub auth_token:        String,
}

impl TelemetryConfig {
	/// Create a [`TelemetryConfig`] from env vars
	#[must_use]
	pub fn new(
		log_filter: EnvFilter,
		service_name: String,
		service_namespace: String,
		environment: String,
		otlp_url: String,
		auth_token: String,
	) -> Self {
		Self {
			log_filter,
			log_format: LogFormat::default(),
			service_name,
			service_namespace,
			service_version: None,
			environment,
			otlp_url,
			auth_token,
		}
	}

	/// Set which build of the service this is, eg. a commit
	#[must_use]
	pub fn with_service_version(mut self, service_version: String) -> Self {
		self.service_version = Some(service_version);
		self
	}

	/// Set the output format of the local (stdout) log layer
	#[must_use]
	pub fn with_log_format(mut self, log_format: LogFormat) -> Self {
		self.log_format = log_format;
		self
	}
}

/// What every span, log line and metric says about this process
fn build_resource(config: &TelemetryConfig) -> Resource {
	let mut attributes = vec![
		KeyValue::new(SERVICE_NAMESPACE, config.service_namespace.clone()),
		// Tells replicas apart, and a restarted one from the one before it
		KeyValue::new(SERVICE_INSTANCE_ID, Uuid::now_v7().to_string()),
		KeyValue::new(DEPLOYMENT_ENVIRONMENT_NAME, config.environment.clone()),
	];

	if let Some(service_version) = &config.service_version {
		attributes
			.push(KeyValue::new(SERVICE_VERSION, service_version.clone()));
	}

	Resource::builder()
		.with_service_name(config.service_name.clone())
		.with_schema_url(attributes, SCHEMA_URL)
		.build()
}

#[allow(clippy::struct_field_names)]
pub struct InstrumentationProvider {
	tracer_provider: SdkTracerProvider,
	logger_provider: SdkLoggerProvider,
	meter_provider:  SdkMeterProvider,
}

impl InstrumentationProvider {
	/// Initialise the telemetry service
	///
	/// # Panics
	/// Panics if building the span exporter fails
	#[must_use]
	pub fn init(config: &TelemetryConfig) -> InstrumentationProvider {
		let fmt_layer = tracing_subscriber::fmt::layer()
			.with_thread_names(true)
			.with_target(true);
		let fmt_layer = match config.log_format {
			LogFormat::Pretty => fmt_layer.pretty().boxed(),
			LogFormat::Compact => fmt_layer.compact().boxed(),
			LogFormat::Json => fmt_layer.json().boxed(),
		};

		let mut otel_meta = MetadataMap::with_capacity(3);
		otel_meta.insert("authorization", config.auth_token.parse().unwrap());
		otel_meta.insert("organization", "default".parse().unwrap());
		otel_meta.insert("stream-name", "default".parse().unwrap());

		let span_exporter = SpanExporter::builder()
			.with_tonic()
			.with_endpoint(config.otlp_url.clone())
			.with_protocol(Protocol::Grpc)
			.with_metadata(otel_meta.clone())
			.build()
			.expect("failed to build OTLP span exporter");

		let log_exporter = LogExporter::builder()
			.with_tonic()
			.with_endpoint(config.otlp_url.clone())
			.with_protocol(Protocol::Grpc)
			.with_metadata(otel_meta.clone())
			.build()
			.expect("failed to build OTLP log exporter");

		let metric_exporter = MetricExporter::builder()
			.with_tonic()
			.with_endpoint(config.otlp_url.clone())
			.with_protocol(Protocol::Grpc)
			.with_metadata(otel_meta.clone())
			.with_temporality(Temporality::Cumulative)
			.build()
			.expect("failed to build OTLP metric exporter");

		let metric_reader = PeriodicReader::builder(metric_exporter)
			.with_interval(Duration::from_secs(45))
			.build();

		let resource = build_resource(config);

		let tracer_provider = SdkTracerProvider::builder()
			.with_batch_exporter(span_exporter)
			.with_resource(resource.clone())
			.build();

		let logger_provider = SdkLoggerProvider::builder()
			.with_batch_exporter(log_exporter)
			.with_resource(resource.clone())
			.build();

		let meter_provider = SdkMeterProvider::builder()
			.with_reader(metric_reader)
			.with_resource(resource.clone())
			.build();

		// Required for W3C `traceparent` injection/extraction through the
		// global propagator (e.g. when propagating context to other services)
		global::set_text_map_propagator(TraceContextPropagator::new());
		global::set_tracer_provider(tracer_provider.clone());
		global::set_meter_provider(meter_provider.clone());

		let tracer = tracer_provider.tracer(config.service_name.clone());

		let otel_tracing_layer =
			tracing_opentelemetry::layer().with_tracer(tracer);
		let otel_logging_layer =
			OpenTelemetryTracingBridge::new(&logger_provider);

		tracing_subscriber::registry()
			.with(config.log_filter.clone())
			.with(fmt_layer)
			.with(otel_tracing_layer)
			.with(otel_logging_layer)
			.init();

		InstrumentationProvider {
			tracer_provider,
			logger_provider,
			meter_provider,
		}
	}
}

impl Drop for InstrumentationProvider {
	fn drop(&mut self) {
		if let Err(err) = self.tracer_provider.shutdown() {
			eprintln!("{err:?}");
		}

		if let Err(err) = self.logger_provider.shutdown() {
			eprintln!("{err:?}");
		}

		if let Err(err) = self.meter_provider.shutdown() {
			eprintln!("{err:?}");
		}
	}
}

#[cfg(test)]
mod tests {
	use opentelemetry::Key;

	use super::*;

	fn config() -> TelemetryConfig {
		TelemetryConfig::new(
			EnvFilter::default(),
			String::from("core"),
			String::from("blokmap"),
			String::from("staging"),
			String::new(),
			String::new(),
		)
	}

	fn attribute(
		resource: &Resource,
		name: &'static str,
	) -> Option<opentelemetry::Value> {
		resource.get(&Key::from_static_str(name))
	}

	#[test]
	fn the_resource_says_which_build_and_replica_it_is() {
		let versioned = config().with_service_version(String::from("82ebf91"));
		let resource = build_resource(&versioned);

		for (name, value) in [
			("service.name", "core"),
			("service.namespace", "blokmap"),
			("service.version", "82ebf91"),
			(DEPLOYMENT_ENVIRONMENT_NAME, "staging"),
		] {
			assert_eq!(attribute(&resource, name), Some(value.into()));
		}

		let another = build_resource(&config());
		assert_eq!(attribute(&another, SERVICE_VERSION), None);
		assert_ne!(
			attribute(&another, SERVICE_INSTANCE_ID),
			attribute(&resource, SERVICE_INSTANCE_ID),
		);
	}
}
