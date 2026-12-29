use opentelemetry::trace::{
	SpanContext,
	SpanId,
	TraceFlags,
	TraceId,
	TraceState,
};

/// Parse the W3C `traceparent` of an event
/// (`00-<trace id>-<span id>-<flags>`) into the remote [`SpanContext`] it
/// names, eg. to continue the trace of the request that caused the event
///
/// Returns [`None`] for anything but a valid version `00` traceparent
#[must_use]
pub fn parse_traceparent(traceparent: &str) -> Option<SpanContext> {
	let mut parts = traceparent.trim().split('-');

	let (Some(version), Some(trace_id), Some(span_id), Some(flags), None) =
		(parts.next(), parts.next(), parts.next(), parts.next(), parts.next())
	else {
		return None;
	};

	if version != "00"
		|| trace_id.len() != 32
		|| span_id.len() != 16
		|| flags.len() != 2
	{
		return None;
	}

	let trace_id = TraceId::from_hex(trace_id).ok()?;
	let span_id = SpanId::from_hex(span_id).ok()?;
	let flags = u8::from_str_radix(flags, 16).ok()?;

	let context = SpanContext::new(
		trace_id,
		span_id,
		TraceFlags::new(flags),
		true,
		TraceState::default(),
	);

	context.is_valid().then_some(context)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn parses_a_traceparent() {
		let context = parse_traceparent(
			"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		)
		.unwrap();

		assert_eq!(
			context.trace_id(),
			TraceId::from_hex("4bf92f3577b34da6a3ce929d0e0e4736").unwrap()
		);
		assert_eq!(
			context.span_id(),
			SpanId::from_hex("00f067aa0ba902b7").unwrap()
		);
		assert!(context.is_sampled());
		assert!(context.is_remote());
	}

	#[test]
	fn rejects_malformed_traceparents() {
		for traceparent in [
			"",
			"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7",
			"01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
			"00-00000000000000000000000000000000-00f067aa0ba902b7-01",
			"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
			"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-00",
			"00-xyz92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		] {
			assert!(parse_traceparent(traceparent).is_none(), "{traceparent}");
		}
	}
}
