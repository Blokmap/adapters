//! The outbox table, which every producer has
//!
//! This is its only definition, so a producer that generates its own schema
//! with the Diesel CLI leaves the table out of that, in its `diesel.toml`:
//!
//! ```toml
//! [print_schema]
//! filter = { except_tables = ["^event_outbox$"] }
//! ```

/// The SQL that creates the table: a producer copies it into a migration of
/// its own, and can check with this that the two are still the same
pub const OUTBOX_SQL: &str = include_str!("../outbox.sql");

diesel::table! {
	use diesel::sql_types::*;

	event_outbox (id) {
		id -> Uuid,
		source -> Text,
		ty -> Text,
		subject -> Nullable<Text>,
		actor_type -> Text,
		actor_id -> Nullable<Uuid>,
		actor_name -> Nullable<Text>,
		occurred_at -> Timestamptz,
		traceparent -> Nullable<Text>,
		eventparent -> Nullable<Uuid>,
		eventroot -> Nullable<Uuid>,
		data -> Jsonb,
		published_at -> Nullable<Timestamptz>,
		attempts -> Int4,
		last_error -> Nullable<Text>,
		failed_at -> Nullable<Timestamptz>,
		next_attempt_at -> Nullable<Timestamptz>,
	}
}

diesel::alias!(
	event_outbox as candidate: CandidateAlias,
	event_outbox as old_events: OldEventsAlias,
);
