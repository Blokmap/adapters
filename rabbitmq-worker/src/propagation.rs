//! Trace context and routing keys in AMQP headers
//!
//! The W3C trace context (`traceparent`, `tracestate`) travels in the
//! headers of a message as long strings, so a consumer continues the trace
//! of its producer.

use lapin::message::Delivery;
use lapin::types::{
	AMQPValue,
	FieldArray,
	FieldTable,
	LongString,
	ShortString,
};
use opentelemetry::propagation::{Extractor, Injector};
use opentelemetry::{Context, global};

/// The RabbitMQ header that routes a message with extra routing keys
/// ("sender-selected distribution")
pub(crate) const CC_HEADER: &str = "CC";

/// The header quorum queues count earlier deliveries of a message in
const DELIVERY_COUNT_HEADER: &str = "x-delivery-count";

/// Writes propagation fields into AMQP headers
struct HeaderInjector<'h>(&'h mut FieldTable);

impl Injector for HeaderInjector<'_> {
	fn set(&mut self, key: &str, value: String) {
		// Propagators only produce short keys
		if let Ok(key) = ShortString::try_new(key) {
			self.0.insert(key, AMQPValue::LongString(LongString::from(value)));
		}
	}
}

/// Reads propagation fields from AMQP headers
struct HeaderExtractor<'h>(&'h FieldTable);

impl Extractor for HeaderExtractor<'_> {
	fn get(&self, key: &str) -> Option<&str> {
		match self.0.inner().get(key)? {
			AMQPValue::LongString(value) => {
				std::str::from_utf8(value.as_bytes()).ok()
			},
			AMQPValue::ShortString(value) => Some(value.as_str()),
			_ => None,
		}
	}

	fn keys(&self) -> Vec<&str> {
		self.0.inner().keys().map(ShortString::as_str).collect()
	}
}

/// Write the trace context of `cx` into `headers`, with the global
/// propagator
pub(crate) fn inject_ctx(ctx: &Context, headers: &mut FieldTable) {
	global::get_text_map_propagator(|propagator| {
		propagator.inject_context(ctx, &mut HeaderInjector(headers));
	});
}

/// The trace context in `headers`, with the global propagator: an empty
/// context if there is none
pub(crate) fn extract_ctx(headers: Option<&FieldTable>) -> Context {
	let Some(headers) = headers else {
		return Context::new();
	};

	global::get_text_map_propagator(|propagator| {
		propagator.extract(&HeaderExtractor(headers))
	})
}

/// The `CC` header for extra routing keys: an array of long strings
pub(crate) fn build_cc_header(keys: &[String]) -> AMQPValue {
	let keys: Vec<AMQPValue> = keys
		.iter()
		.map(|key| AMQPValue::LongString(LongString::from(key.as_str())))
		.collect();

	AMQPValue::FieldArray(FieldArray::from(keys))
}

/// How often a message was delivered before: the `x-delivery-count` header
/// of quorum queues, else 1 if the broker marked it redelivered
pub(crate) fn extract_delivery_count(delivery: &Delivery) -> i64 {
	let header = delivery
		.properties
		.headers()
		.as_ref()
		.and_then(|headers| headers.inner().get(DELIVERY_COUNT_HEADER));

	let count = match header {
		Some(AMQPValue::LongLongInt(count)) => Some(*count),
		Some(AMQPValue::LongInt(count)) => Some(i64::from(*count)),
		Some(AMQPValue::LongUInt(count)) => Some(i64::from(*count)),
		Some(AMQPValue::ShortInt(count)) => Some(i64::from(*count)),
		Some(AMQPValue::ShortUInt(count)) => Some(i64::from(*count)),
		_ => None,
	};

	count.unwrap_or(i64::from(delivery.redelivered))
}

#[cfg(test)]
mod tests {
	use lapin::BasicProperties;
	use opentelemetry::trace::{
		SpanContext,
		SpanId,
		TraceContextExt,
		TraceFlags,
		TraceId,
		TraceState,
	};
	use opentelemetry_sdk::propagation::TraceContextPropagator;

	use super::*;

	fn span_context() -> SpanContext {
		SpanContext::new(
			TraceId::from_hex("4bf92f3577b34da6a3ce929d0e0e4736").unwrap(),
			SpanId::from_hex("00f067aa0ba902b7").unwrap(),
			TraceFlags::SAMPLED,
			false,
			TraceState::default(),
		)
	}

	fn delivery(headers: FieldTable, redelivered: bool) -> Delivery {
		let mut delivery = Delivery::mock(
			1,
			ShortString::from(""),
			ShortString::from("queue"),
			redelivered,
			vec![],
		);
		delivery.properties = BasicProperties::default().with_headers(headers);

		delivery
	}

	#[test]
	fn the_trace_context_survives_a_round_trip() {
		global::set_text_map_propagator(TraceContextPropagator::new());

		let mut headers = FieldTable::default();
		headers.insert(
			ShortString::from("custom"),
			AMQPValue::LongString(LongString::from("kept")),
		);

		let cx = Context::new().with_remote_span_context(span_context());
		inject_ctx(&cx, &mut headers);

		assert!(matches!(
			headers.inner().get("traceparent"),
			Some(AMQPValue::LongString(_))
		));
		assert!(headers.inner().contains_key("custom"));

		let extracted = extract_ctx(Some(&headers));
		let extracted = extracted.span().span_context().clone();

		assert_eq!(extracted.trace_id(), span_context().trace_id());
		assert_eq!(extracted.span_id(), span_context().span_id());
		assert!(extracted.is_remote());

		assert!(!extract_ctx(None).span().span_context().is_valid());
	}

	#[test]
	fn cc_is_an_array_of_long_strings_in_order() {
		let header =
			build_cc_header(&[String::from("a.1"), String::from("b.2")]);

		let AMQPValue::FieldArray(keys) = header else {
			panic!("CC must be an array, got {header:?}");
		};

		let keys: Vec<&[u8]> = keys
			.as_slice()
			.iter()
			.map(|key| {
				let AMQPValue::LongString(key) = key else {
					panic!("CC keys must be long strings, got {key:?}");
				};
				key.as_bytes()
			})
			.collect();

		assert_eq!(keys, [b"a.1".as_slice(), b"b.2".as_slice()]);
	}

	#[test]
	fn the_delivery_count_prefers_the_header() {
		let mut headers = FieldTable::default();
		headers.insert(
			ShortString::from(DELIVERY_COUNT_HEADER),
			AMQPValue::LongLongInt(3),
		);

		assert_eq!(extract_delivery_count(&delivery(headers, true)), 3);
		assert_eq!(
			extract_delivery_count(&delivery(FieldTable::default(), true)),
			1
		);
		assert_eq!(
			extract_delivery_count(&delivery(FieldTable::default(), false)),
			0
		);
	}
}
