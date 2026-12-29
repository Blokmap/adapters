//! The queries of the publisher
//!
//! A publisher claims a batch of unpublished events by setting a lease on
//! them (`next_attempt_at`), publishes them outside of any transaction, then
//! marks them published. Claims skip locked and leased rows, so publishers of
//! several replicas never publish the same rows at once, and one that dies
//! only holds its rows until their lease ends.

use db::{
	DbConn,
	DbOp,
	DbQueryResult,
	EventId,
	db_namespace,
	observe,
	observe_rows,
};
use diesel::dsl::{count_star, exists, min};
use diesel::pg::Pg;
use diesel::prelude::*;
use jiff::civil::Date;
use jiff::tz::TimeZone;
use jiff::{Timestamp, ToSpan};
use opentelemetry_semantic_conventions::attribute::{
	DB_COLLECTION_NAME,
	DB_NAMESPACE,
	DB_OPERATION_BATCH_SIZE,
	DB_OPERATION_NAME,
	DB_QUERY_SUMMARY,
	DB_SYSTEM_NAME,
};
use tracing::instrument;

use crate::outbox::OutboxDayCounted;
use crate::schema::{candidate, event_outbox, old_events};
use crate::{Event, EventPayload};

const DATABASE_TARGET: &str = otel::build_target!("database");

/// An event a publisher claimed
#[derive(Clone, Debug, Queryable, Selectable)]
#[diesel(check_for_backend(Pg))]
pub struct Claimed {
	#[diesel(embed)]
	pub event:    Event,
	/// How often the broker refused it before
	#[diesel(select_expression = event_outbox::attempts)]
	pub attempts: i32,
}

/// The unpublished events of the outbox
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OutboxStats {
	/// Events waiting to be published, also those waiting to be tried again
	pub pending:            u64,
	/// When the oldest of them occurred
	pub oldest_occurred_at: Option<Timestamp>,
	/// Events the publisher gave up on, which need a human
	pub failed:             u64,
}

/// Claim up to `limit` events that are due, oldest first, until
/// `lease_until`: no other publisher claims them before then, unless they
/// are [released](release)
///
/// # Returns
/// The claimed events, oldest first
#[instrument(
	skip_all,
	level = "debug",
	target = DATABASE_TARGET,
	fields(
		otel.name = "UPDATE event_outbox",
		otel.kind = "client",
		{DB_SYSTEM_NAME} = "postgresql",
		{DB_COLLECTION_NAME} = "event_outbox",
		{DB_NAMESPACE} = db_namespace(),
		{DB_OPERATION_NAME} = "UPDATE",
		{DB_QUERY_SUMMARY} = "UPDATE event_outbox",
	),
)]
#[inline]
pub fn claim(
	limit: i64,
	now: Timestamp,
	lease_until: Timestamp,
	conn: &mut DbConn,
) -> DbQueryResult<Vec<Claimed>> {
	// A subquery on the table it updates needs an alias of its own
	let next_attempt_at = candidate.field(event_outbox::next_attempt_at);

	let due = candidate
		.filter(candidate.field(event_outbox::published_at).is_null())
		.filter(candidate.field(event_outbox::failed_at).is_null())
		.filter(next_attempt_at.is_null().or(next_attempt_at.le(now)))
		.order((
			candidate.field(event_outbox::occurred_at),
			candidate.field(event_outbox::id),
		))
		.limit(limit)
		.select(candidate.field(event_outbox::id))
		.for_update()
		.skip_locked();

	let mut claimed = observe_rows(DbOp::update("event_outbox"), || {
		diesel::update(event_outbox::table.filter(event_outbox::id.eq_any(due)))
			.set(event_outbox::next_attempt_at.eq(lease_until))
			.returning(Claimed::as_select())
			.get_results::<Claimed>(conn)
	})?;

	// RETURNING keeps no order
	claimed
		.sort_by_key(|claimed| (claimed.event.occurred_at, claimed.event.id));

	Ok(claimed)
}

/// Mark claimed events as published
#[instrument(
	skip_all,
	level = "debug",
	target = DATABASE_TARGET,
	fields(
		otel.name = "UPDATE event_outbox",
		otel.kind = "client",
		{DB_SYSTEM_NAME} = "postgresql",
		{DB_COLLECTION_NAME} = "event_outbox",
		{DB_NAMESPACE} = db_namespace(),
		{DB_OPERATION_NAME} = "UPDATE",
		{DB_OPERATION_BATCH_SIZE} = ids.len(),
		{DB_QUERY_SUMMARY} = "UPDATE event_outbox",
	),
)]
#[inline]
pub fn mark_published(
	ids: &[EventId],
	now: Timestamp,
	conn: &mut DbConn,
) -> DbQueryResult<usize> {
	observe(DbOp::update("event_outbox"), || {
		diesel::update(event_outbox::table.filter(event_outbox::id.eq_any(ids)))
			.set((
				event_outbox::published_at.eq(now),
				event_outbox::next_attempt_at.eq(None::<Timestamp>),
			))
			.execute(conn)
	})
	.map_err(Into::into)
}

/// Record that the broker refused a claimed event: it is tried again from
/// `next_attempt_at`, or never again if `failed_at` is set
#[instrument(
	skip_all,
	level = "debug",
	target = DATABASE_TARGET,
	fields(
		otel.name = "UPDATE event_outbox",
		otel.kind = "client",
		{DB_SYSTEM_NAME} = "postgresql",
		{DB_COLLECTION_NAME} = "event_outbox",
		{DB_NAMESPACE} = db_namespace(),
		{DB_OPERATION_NAME} = "UPDATE",
		{DB_QUERY_SUMMARY} = "UPDATE event_outbox",
	),
)]
#[inline]
pub fn record_refusal(
	id: EventId,
	error: &str,
	next_attempt_at: Timestamp,
	failed_at: Option<Timestamp>,
	conn: &mut DbConn,
) -> DbQueryResult<usize> {
	observe(DbOp::update("event_outbox"), || {
		diesel::update(event_outbox::table.find(id))
			.set((
				event_outbox::attempts.eq(event_outbox::attempts + 1),
				event_outbox::last_error.eq(error),
				event_outbox::next_attempt_at.eq(next_attempt_at),
				event_outbox::failed_at.eq(failed_at),
			))
			.execute(conn)
	})
	.map_err(Into::into)
}

/// Let go of claimed events that were not published, eg. as the channel
/// failed: they can be claimed again right away
#[instrument(
	skip_all,
	level = "debug",
	target = DATABASE_TARGET,
	fields(
		otel.name = "UPDATE event_outbox",
		otel.kind = "client",
		{DB_SYSTEM_NAME} = "postgresql",
		{DB_COLLECTION_NAME} = "event_outbox",
		{DB_NAMESPACE} = db_namespace(),
		{DB_OPERATION_NAME} = "UPDATE",
		{DB_OPERATION_BATCH_SIZE} = ids.len(),
		{DB_QUERY_SUMMARY} = "UPDATE event_outbox",
	),
)]
#[inline]
pub fn release(ids: &[EventId], conn: &mut DbConn) -> DbQueryResult<usize> {
	observe(DbOp::update("event_outbox"), || {
		diesel::update(
			event_outbox::table
				.filter(event_outbox::id.eq_any(ids))
				.filter(event_outbox::published_at.is_null()),
		)
		.set(event_outbox::next_attempt_at.eq(None::<Timestamp>))
		.execute(conn)
	})
	.map_err(Into::into)
}

/// Get the [`OutboxStats`]
#[instrument(
	skip_all,
	level = "debug",
	target = DATABASE_TARGET,
	fields(
		otel.name = "SELECT event_outbox",
		otel.kind = "client",
		{DB_SYSTEM_NAME} = "postgresql",
		{DB_COLLECTION_NAME} = "event_outbox",
		{DB_NAMESPACE} = db_namespace(),
		{DB_OPERATION_NAME} = "SELECT",
		{DB_QUERY_SUMMARY} = "SELECT event_outbox",
	),
)]
#[inline]
pub fn stats(conn: &mut DbConn) -> DbQueryResult<OutboxStats> {
	observe(DbOp::select("event_outbox"), || {
		let (pending, oldest_occurred_at) = event_outbox::table
			.filter(event_outbox::published_at.is_null())
			.filter(event_outbox::failed_at.is_null())
			.select((count_star(), min(event_outbox::occurred_at)))
			.get_result::<(i64, Option<Timestamp>)>(conn)?;

		let failed = event_outbox::table
			.filter(event_outbox::failed_at.is_not_null())
			.select(count_star())
			.get_result::<i64>(conn)?;

		QueryResult::Ok(OutboxStats {
			pending: u64::try_from(pending).unwrap_or_default(),
			oldest_occurred_at,
			failed: u64::try_from(failed).unwrap_or_default(),
		})
	})
	.map_err(Into::into)
}

/// Delete up to `limit` events published before `cutoff`
///
/// # Returns
/// How many were deleted: fewer than `limit` once none are left
#[instrument(
	skip_all,
	level = "debug",
	target = DATABASE_TARGET,
	fields(
		otel.name = "DELETE event_outbox",
		otel.kind = "client",
		{DB_SYSTEM_NAME} = "postgresql",
		{DB_COLLECTION_NAME} = "event_outbox",
		{DB_NAMESPACE} = db_namespace(),
		{DB_OPERATION_NAME} = "DELETE",
		{DB_QUERY_SUMMARY} = "DELETE event_outbox",
	),
)]
#[inline]
pub fn delete_published_before(
	cutoff: Timestamp,
	limit: i64,
	conn: &mut DbConn,
) -> DbQueryResult<usize> {
	let chunk = old_events
		.filter(old_events.field(event_outbox::published_at).lt(cutoff))
		.select(old_events.field(event_outbox::id))
		.limit(limit)
		.for_update()
		.skip_locked();

	observe(DbOp::delete("event_outbox"), || {
		diesel::delete(
			event_outbox::table.filter(event_outbox::id.eq_any(chunk)),
		)
		.execute(conn)
	})
	.map_err(Into::into)
}

/// How many events occurred on a day in UTC, published or not
#[instrument(
	skip_all,
	level = "debug",
	target = DATABASE_TARGET,
	fields(
		otel.name = "SELECT event_outbox",
		otel.kind = "client",
		{DB_SYSTEM_NAME} = "postgresql",
		{DB_COLLECTION_NAME} = "event_outbox",
		{DB_NAMESPACE} = db_namespace(),
		{DB_OPERATION_NAME} = "SELECT",
		{DB_QUERY_SUMMARY} = "SELECT event_outbox",
	),
)]
#[inline]
pub fn count_day(day: Date, conn: &mut DbConn) -> DbQueryResult<i64> {
	let start = start_of(day);
	let end = start_of(day.saturating_add(1.day()));

	observe(DbOp::select("event_outbox"), || {
		event_outbox::table
			.filter(event_outbox::occurred_at.ge(start))
			.filter(event_outbox::occurred_at.lt(end))
			.select(count_star())
			.get_result(conn)
	})
	.map_err(Into::into)
}

/// Up to `limit` events that occurred from `from` until `until` (exclusive),
/// published or not, with an ID after `after`
///
/// # Returns
/// The events in order of their IDs, which is about the order they occurred
/// in: fewer than `limit` once none are left
#[instrument(
	skip_all,
	level = "debug",
	target = DATABASE_TARGET,
	fields(
		otel.name = "SELECT event_outbox",
		otel.kind = "client",
		{DB_SYSTEM_NAME} = "postgresql",
		{DB_COLLECTION_NAME} = "event_outbox",
		{DB_NAMESPACE} = db_namespace(),
		{DB_OPERATION_NAME} = "SELECT",
		{DB_QUERY_SUMMARY} = "SELECT event_outbox",
	),
)]
#[inline]
pub fn occurred_between(
	from: Timestamp,
	until: Timestamp,
	after: EventId,
	limit: i64,
	conn: &mut DbConn,
) -> DbQueryResult<Vec<Event>> {
	observe_rows(DbOp::select("event_outbox"), || {
		event_outbox::table
			.filter(event_outbox::occurred_at.ge(from))
			.filter(event_outbox::occurred_at.lt(until))
			.filter(event_outbox::id.gt(after))
			.order(event_outbox::id)
			.limit(limit)
			.select(Event::as_select())
			.get_results(conn)
	})
	.map_err(Into::into)
}

/// Whether the outbox has the [count](OutboxDayCounted) of a day already
#[instrument(
	skip_all,
	level = "debug",
	target = DATABASE_TARGET,
	fields(
		otel.name = "SELECT event_outbox",
		otel.kind = "client",
		{DB_SYSTEM_NAME} = "postgresql",
		{DB_COLLECTION_NAME} = "event_outbox",
		{DB_NAMESPACE} = db_namespace(),
		{DB_OPERATION_NAME} = "SELECT",
		{DB_QUERY_SUMMARY} = "SELECT event_outbox",
	),
)]
#[inline]
pub fn is_day_counted(day: Date, conn: &mut DbConn) -> DbQueryResult<bool> {
	observe(DbOp::select("event_outbox"), || {
		diesel::select(exists(
			event_outbox::table
				.filter(event_outbox::ty.eq(OutboxDayCounted::TYPE))
				.filter(event_outbox::subject.eq(day.to_string())),
		))
		.get_result(conn)
	})
	.map_err(Into::into)
}

/// The moment a day starts in UTC
fn start_of(day: Date) -> Timestamp {
	day.to_zoned_datetime(TimeZone::UTC)
		.map_or(Timestamp::MAX, |start| start.timestamp())
}
