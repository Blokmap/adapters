//! Diesel connection instrumentation
//!
//! Diesel reports the start and end of every statement, but not which table
//! or operation it is about, so the conventional query attributes come from
//! the query functions (see [`observe`](crate::observe)). This only does what
//! diesel can do exactly: count statements, and record the parameterized SQL
//! of the current query span

use std::cell::Cell;
use std::fmt::{self, Write};

use diesel::connection::{
	Instrumentation,
	InstrumentationEvent,
	set_default_instrumentation,
};
use opentelemetry_semantic_conventions::attribute::DB_QUERY_TEXT;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::metrics::query_span;

/// Longest query text recorded on a span, in bytes
const MAX_QUERY_TEXT_LEN: usize = 2048;

/// What diesel appends to a query's [`Display`](fmt::Display) output, followed
/// by the bind values, which must never be recorded
const BINDS_MARKER: &str = " -- binds: ";

/// Statements that only manage transactions, their text is not recorded
const TRANSACTION_STATEMENTS: [&str; 5] =
	["BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE"];

thread_local! {
	/// Statements finished on this thread since the last
	/// [`take_query_count`]
	///
	/// A database operation runs synchronously on a single blocking thread,
	/// so this counts exactly the statements of that operation
	static QUERY_COUNT: Cell<u32> = const { Cell::new(0) };
}

/// Get the number of statements finished on this thread, and reset it
#[inline]
pub(crate) fn take_query_count() -> u32 { QUERY_COUNT.replace(0) }

/// Install [`BlokmapInstrumentation`] on every connection created from now
/// on
pub(crate) fn install() {
	// The signature `set_default_instrumentation` expects
	#[allow(clippy::unnecessary_wraps)]
	fn instrumentation() -> Option<Box<dyn Instrumentation>> {
		Some(Box::new(BlokmapInstrumentation))
	}

	if let Err(e) = set_default_instrumentation(instrumentation) {
		error!("failed to install database instrumentation: {e}");
	}
}

/// Counts statements and records their parameterized SQL, see the module
/// docs
pub(crate) struct BlokmapInstrumentation;

impl Instrumentation for BlokmapInstrumentation {
	fn on_connection_event(&mut self, event: InstrumentationEvent<'_>) {
		match event {
			InstrumentationEvent::StartQuery { query, .. } => {
				let Some(span) = query_span() else {
					return;
				};

				if let Some(text) = query_text(query) {
					span.set_attribute(DB_QUERY_TEXT, text);
				}
			},
			InstrumentationEvent::FinishQuery { .. } => {
				QUERY_COUNT.set(QUERY_COUNT.get().saturating_add(1));
			},
			_ => {},
		}
	}
}

/// The parameterized SQL of a query, without its bind values and cut off at
/// [`MAX_QUERY_TEXT_LEN`]
///
/// [`None`] for statements that only manage transactions
fn query_text(query: &dyn fmt::Display) -> Option<String> {
	let mut writer = SqlWriter::default();
	// Errors only mean the writer stopped early
	let _ = write!(writer, "{query}");

	let text = writer.text;
	let keyword = text.split_whitespace().next().unwrap_or_default();

	if text.is_empty() || TRANSACTION_STATEMENTS.contains(&keyword) {
		return None;
	}

	Some(text)
}

/// A [`fmt::Write`] that stops accepting text at the [`BINDS_MARKER`] or
/// once [`MAX_QUERY_TEXT_LEN`] is reached
///
/// Stopping is signalled with [`fmt::Error`], so the bind values are never
/// formatted at all
#[derive(Default)]
struct SqlWriter {
	text: String,
}

impl Write for SqlWriter {
	fn write_str(&mut self, s: &str) -> fmt::Result {
		// The marker may be split over two writes, so search from just before
		// the new text
		let search_from = floor_char_boundary(
			&self.text,
			self.text.len().saturating_sub(BINDS_MARKER.len()),
		);

		self.text.push_str(s);

		if let Some(i) = self.text[search_from..].find(BINDS_MARKER) {
			self.text.truncate(search_from + i);
			return Err(fmt::Error);
		}

		if self.text.len() > MAX_QUERY_TEXT_LEN {
			let end = floor_char_boundary(&self.text, MAX_QUERY_TEXT_LEN);
			self.text.truncate(end);
			return Err(fmt::Error);
		}

		Ok(())
	}
}

/// The largest char boundary of `s` at or before `i`
fn floor_char_boundary(s: &str, mut i: usize) -> usize {
	while !s.is_char_boundary(i) {
		i -= 1;
	}

	i
}

#[cfg(test)]
mod tests {
	use std::fmt;

	use diesel::debug_query;
	use diesel::dsl::sql;
	use diesel::pg::Pg;
	use diesel::sql_types::Integer;

	use super::{MAX_QUERY_TEXT_LEN, query_text};

	struct Chunks<'a>(&'a [&'a str]);

	impl fmt::Display for Chunks<'_> {
		fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
			for chunk in self.0 {
				f.write_str(chunk)?;
			}
			Ok(())
		}
	}

	#[test]
	fn bind_values_are_cut_off() {
		let query =
			diesel::select(sql::<Integer>("1 + ").bind::<Integer, _>(41));
		let debug = debug_query::<Pg, _>(&query);

		// Sanity check that diesel still renders the binds like this
		assert!(debug.to_string().contains("-- binds: [41]"));

		let text = query_text(&debug).unwrap();
		assert_eq!(text, "SELECT 1 + $1");
	}

	#[test]
	fn a_marker_split_over_writes_is_found() {
		let query = Chunks(&["SELECT $1", " -- bi", "nds: [", "\"secret\"]"]);

		assert_eq!(query_text(&query).unwrap(), "SELECT $1");
	}

	#[test]
	fn long_queries_are_truncated() {
		let long = "x".repeat(3 * MAX_QUERY_TEXT_LEN);
		let query = Chunks(&["SELECT ", &long, " -- binds: []"]);

		let text = query_text(&query).unwrap();
		assert_eq!(text.len(), MAX_QUERY_TEXT_LEN);
		assert!(text.starts_with("SELECT xxx"));
	}

	#[test]
	fn transaction_statements_are_skipped() {
		for statement in ["BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT sp_1"] {
			assert_eq!(query_text(&Chunks(&[statement])), None);
		}
	}
}
