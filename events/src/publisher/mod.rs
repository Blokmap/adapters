//! The outbox publisher: publishes the events of the outbox to RabbitMQ
//!
//! Every change writes its events to the `event_outbox` table, in its own
//! transaction. The publisher publishes them as structured `CloudEvent`s to
//! the `events` topic exchange, with their type as routing key, and marks them
//! published once the broker confirms them. Delivery is at least once:
//! consumers drop the events they already have by their id.
//!
//! It wakes when this replica commits events, and every [`POLL_INTERVAL`]
//! for the rest: events of replicas that died, and events waiting to be
//! tried again. Publishers of several replicas claim different events.
//!
//! The events service declares the exchange, along with a queue that gets
//! every event: until it does, the publisher can't be set up, and events wait
//! in the outbox. An event that reaches no queue at all is refused, as the
//! broker would confirm and forget it otherwise.
//!
//! Once a day it also [counts](OutboxDayCounted) the events of the day before,
//! so the events service can tell whether it got all of them. If it didn't,
//! [`republish`] gives it a part of the outbox again.

use std::sync::Arc;
use std::time::Duration;

use db::{
	Actor,
	DbClient,
	DbInteractionError,
	DbQueryResult,
	EventId,
	ScopedDbClient,
};
use error_type::ErrorType;
use jiff::civil::Date;
use jiff::tz::TimeZone;
use jiff::{SignedDuration, Timestamp};
use lapin::options::{ConfirmSelectOptions, ExchangeDeclareOptions};
use lapin::types::{FieldTable, ShortString};
use lapin::{Channel, ExchangeKind};
use opentelemetry::trace::SpanContext;
use opentelemetry_semantic_conventions::attribute::{
	CLOUDEVENTS_EVENT_ID,
	CLOUDEVENTS_EVENT_TYPE,
	ERROR_TYPE,
};
use rabbitmq_worker::{
	MessageDeliveryResult,
	OutgoingMessage,
	RabbitMQError,
	RabbitMQWorkerManager,
	RmqWorker,
	ShutdownSignalReceiver,
	publish_confirmed,
};
use thiserror::Error;
use tokio::time::MissedTickBehavior;
use tracing::field::Empty;
use tracing::{Instrument, Level, Span, event, info_span};

mod attributes;
mod metrics;
mod queries;
mod republish;

pub use attributes::*;
pub use queries::*;
pub use republish::*;

use self::metrics::{GaugeState, METRICS, register_global_gauges};
use crate::outbox::OutboxDayCounted;
use crate::{Event, EventSource, parse_traceparent};

const TARGET: &str = otel::build_target!("worker", "outbox");

/// The actor of the changes the publisher makes
const ACTOR: Actor = Actor::System("event_publisher");

/// The content type of a `CloudEvent` in structured mode
pub const CONTENT_TYPE: &str = "application/cloudevents+json";

/// The most events claimed and published at once
const BATCH_SIZE: i64 = 100;
/// How long claimed events are the publisher's: if it dies, other publishers
/// take them over after this
pub const LEASE: SignedDuration = SignedDuration::from_secs(30);
/// How often the publisher looks for events it was not woken for, and the
/// gauges are refreshed
const POLL_INTERVAL: Duration = Duration::from_secs(5);

/// How often an event is tried before it is given up on
pub const MAX_ATTEMPTS: i32 = 10;
/// The longest wait before an event is tried again
const MAX_RETRY_DELAY: SignedDuration = SignedDuration::from_mins(5);

/// How long published events are kept, eg. to [republish] them
pub const RETENTION: SignedDuration = SignedDuration::from_hours(7 * 24);
/// How often published events past [`RETENTION`] are deleted
const CLEANUP_INTERVAL: Duration = Duration::from_hours(1);
/// The most events deleted per statement, to keep the locks short
const CLEANUP_CHUNK: i64 = 10_000;

/// How long after a day (in UTC) its events are counted, so transactions that
/// started on that day have committed
const COUNT_DELAY: SignedDuration = SignedDuration::from_hours(1);

/// Start publishing the outbox of `producer`, eg. `core`, to `exchange`: the
/// publisher on `rabbitmq`, and a task that refreshes the outbox gauges,
/// deletes old events and counts those of every day
///
/// Must be called from a Tokio runtime, after the global meter provider is
/// set up
pub fn start(
	rabbitmq: &RabbitMQWorkerManager,
	db: DbClient,
	exchange: String,
	producer: &'static str,
) {
	let publisher = EventPublisher::new(db, exchange, producer);

	register_global_gauges(&publisher.gauges);

	tokio::spawn(publisher.clone().maintain());
	rabbitmq.spawn(publisher);
}

/// Publishes the outbox, see the [module](self) docs
#[derive(Clone)]
pub struct EventPublisher {
	db:       ScopedDbClient,
	exchange: String,
	/// Which service the events come from
	producer: &'static str,
	gauges:   Arc<GaugeState>,
}

impl RmqWorker for EventPublisher {
	fn name(&self) -> &'static str { "outbox" }

	/// Enable publisher confirms, and check that the exchange exists
	async fn setup(&mut self, channel: &Channel) -> Result<(), RabbitMQError> {
		channel.confirm_select(ConfirmSelectOptions::default()).await?;

		// Passive: fails if the events service has not declared it yet
		channel
			.exchange_declare(
				ShortString::from(self.exchange.as_str()),
				ExchangeKind::Topic,
				ExchangeDeclareOptions {
					passive: true,
					..ExchangeDeclareOptions::default()
				},
				FieldTable::default(),
			)
			.await?;

		Ok(())
	}

	async fn run(
		&mut self,
		channel: &Channel,
		shutdown_rx: &mut ShutdownSignalReceiver,
	) -> Result<(), RabbitMQError> {
		// The first tick is immediate: publish what waited for the channel
		let mut poll = tokio::time::interval(POLL_INTERVAL);
		poll.set_missed_tick_behavior(MissedTickBehavior::Delay);

		loop {
			tokio::select! {
				biased;
				() = shutdown_rx.wait() => return Ok(()),
				() = db::event_notifier().notified() => {},
				_ = poll.tick() => {
					let has_none_pending = self
						.gauges
						.get()
						.is_some_and(|stats| stats.pending == 0);

					if has_none_pending {
						continue;
					}
				},
			}

			// Publish until none are left, finishing the batch in flight at
			// shutdown
			loop {
				let span = info_span!(
					target: TARGET,
					parent: None,
					"event.publisher",
					otel.name = "event publisher",
					otel.kind = "internal",
					{OUTBOX_CLAIMED_COUNT} = Empty,
				);

				let is_full =
					self.publish_batch(channel).instrument(span).await?;

				if shutdown_rx.is_signalled() {
					return Ok(());
				}

				if !is_full {
					break;
				}
			}
		}
	}
}

/// A claimed event that the broker refused, or that could not be sent
pub struct EventPublishRefusal {
	id:         EventId,
	ty:         String,
	/// How often it was refused before
	attempts:   i32,
	error_type: &'static str,
	error:      String,
	/// Its publish span, if it was published
	span:       Span,
}

/// What becomes of a refused event
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RefusalOutcome {
	/// It is claimed again from `at`
	Retry { at: Timestamp },
	/// That was its last attempt, it is given up on
	GiveUp,
}

impl EventPublishRefusal {
	/// A refusal of a claimed event, outside of any publish span
	#[inline]
	#[must_use]
	pub fn new(
		id: EventId,
		ty: String,
		attempts: i32,
		error_type: &'static str,
		error: impl Into<String>,
	) -> Self {
		Self {
			id,
			ty,
			attempts,
			error_type,
			error: error.into(),
			span: Span::none(),
		}
	}

	/// The attempt that was refused, counting from 1
	fn attempt(&self) -> i32 { self.attempts.saturating_add(1) }

	/// What becomes of it, refused at `now`
	fn outcome(&self, now: Timestamp) -> RefusalOutcome {
		if self.attempt() >= MAX_ATTEMPTS {
			RefusalOutcome::GiveUp
		} else {
			RefusalOutcome::Retry { at: now + retry_delay(self.attempts) }
		}
	}
}

impl EventPublisher {
	/// A publisher of the outbox of `producer` to `exchange`
	///
	/// Its outbox stats are its own: [`start`] registers them as the global
	/// gauges
	#[must_use]
	pub fn new(
		db: DbClient,
		exchange: impl Into<String>,
		producer: &'static str,
	) -> Self {
		Self {
			db: db.scoped(ACTOR),
			exchange: exchange.into(),
			producer,
			gauges: Arc::default(),
		}
	}

	/// The outbox stats of the last [refresh](Self::refresh_stats), [`None`]
	/// before the first
	#[inline]
	#[must_use]
	pub fn stats(&self) -> Option<OutboxStats> { self.gauges.get() }

	/// Claim a batch of events, publish them, and record what became of
	/// them
	///
	/// # Returns
	/// Whether the batch was full, so more may be waiting. Errors if the
	/// channel failed: the events it did not publish are released.
	async fn publish_batch(
		&self,
		channel: &Channel,
	) -> Result<bool, RabbitMQError> {
		let now = Timestamp::now();

		let claimed = self
			.db
			.run_flat::<_, _, _, DbInteractionError>(move |ctx| {
				claim(BATCH_SIZE, now, now + LEASE, ctx.conn)
			})
			.await;

		let claimed = match claimed {
			Ok(claimed) => claimed,
			Err(e) => {
				event!(
					name: "outbox.claim_failed",
					target: TARGET,
					Level::WARN,
					{ERROR_TYPE} = e.error_type(),
					"failed to claim outbox events: {e}",
				);
				return Ok(false);
			},
		};

		Span::current().record(OUTBOX_CLAIMED_COUNT, claimed.len());

		let is_full = usize::try_from(BATCH_SIZE)
			.is_ok_and(|batch_size| claimed.len() >= batch_size);

		if claimed.is_empty() {
			return Ok(false);
		}

		let mut refusals = vec![];
		let mut sendable = Vec::with_capacity(claimed.len());

		for Claimed { event, attempts } in claimed {
			let (id, ty) = (event.id, event.ty.clone());
			let parent = parent_of(&event);

			match build_message(event, &self.exchange, &ty, self.producer) {
				Ok(message) => {
					sendable.push((id, ty, attempts, message, parent));
				},
				Err(e) => {
					refusals.push(EventPublishRefusal {
						id,
						ty,
						attempts,
						error_type: "invalid_event",
						error: e.to_string(),
						span: Span::none(),
					});
				},
			}
		}

		let messages: Vec<(&OutgoingMessage, &SpanContext)> = sendable
			.iter()
			.map(|(_, _, _, message, parent)| (message, parent))
			.collect();
		let (deliveries, failure) = publish_confirmed(channel, &messages).await;
		drop(messages);

		let mut published = Vec::with_capacity(sendable.len());
		let mut unsent = vec![];

		for ((id, ty, attempts, ..), (delivery, span)) in
			sendable.into_iter().zip(deliveries)
		{
			match delivery {
				MessageDeliveryResult::Confirmed => published.push((id, ty)),
				MessageDeliveryResult::Unsent => unsent.push(id),
				MessageDeliveryResult::Refused(error_type) => {
					refusals.push(EventPublishRefusal {
						id,
						ty,
						attempts,
						error_type,
						error: String::from("the broker refused the event"),
						span,
					});
				},
			}
		}

		self.settle(published, refusals, unsent).await;

		match failure {
			Some(e) => Err(e.into()),
			None => Ok(is_full),
		}
	}

	/// Record what became of a batch: published, refused, or released to be
	/// claimed again
	///
	/// If this fails, the events are published again once their lease ends
	pub async fn settle(
		&self,
		published: Vec<(EventId, String)>,
		refusals: Vec<EventPublishRefusal>,
		unsent: Vec<EventId>,
	) {
		let now = Timestamp::now();

		let published_ids: Vec<EventId> =
			published.iter().map(|&(id, _)| id).collect();
		let refusals: Vec<(EventPublishRefusal, RefusalOutcome)> = refusals
			.into_iter()
			.map(|refusal| {
				let outcome = refusal.outcome(now);

				(refusal, outcome)
			})
			.collect();
		let refused: Vec<(EventId, String, Timestamp, Option<Timestamp>)> =
			refusals
				.iter()
				.map(|(refusal, outcome)| {
					let error =
						format!("{}: {}", refusal.error_type, refusal.error);
					let (next_attempt_at, failed_at) = match *outcome {
						RefusalOutcome::Retry { at } => (at, None),
						RefusalOutcome::GiveUp => (now, Some(now)),
					};

					(refusal.id, error, next_attempt_at, failed_at)
				})
				.collect();

		let settled = self
			.db
			.run_flat::<_, _, _, DbInteractionError>(
				move |ctx| -> DbQueryResult<()> {
					if !published_ids.is_empty() {
						mark_published(&published_ids, now, ctx.conn)?;
					}

					for (id, error, next_attempt_at, failed_at) in &refused {
						record_refusal(
							*id,
							error,
							*next_attempt_at,
							*failed_at,
							ctx.conn,
						)?;
					}

					if !unsent.is_empty() {
						release(&unsent, ctx.conn)?;
					}

					Ok(())
				},
			)
			.await;

		if let Err(e) = settled {
			event!(
				name: "outbox.settle_failed",
				target: TARGET,
				Level::WARN,
				{ERROR_TYPE} = e.error_type(),
				"failed to record what became of outbox events, they are \
				 published again: {e}",
			);
			return;
		}

		METRICS.record_published(published.iter().map(|(_, ty)| ty.as_str()));

		for (refusal, outcome) in &refusals {
			log_refusal(refusal, *outcome);
		}
	}

	/// Every [`POLL_INTERVAL`], refresh the outbox gauges, and every
	/// [`CLEANUP_INTERVAL`], count the events of yesterday if that wasn't
	/// done yet, and delete the events published before [`RETENTION`]. Runs
	/// without RabbitMQ: the gauges show events piling up while it is
	/// unreachable.
	async fn maintain(self) {
		let mut refresh = tokio::time::interval(POLL_INTERVAL);
		refresh.set_missed_tick_behavior(MissedTickBehavior::Delay);

		let mut cleanup = tokio::time::interval(CLEANUP_INTERVAL);
		cleanup.set_missed_tick_behavior(MissedTickBehavior::Delay);

		loop {
			tokio::select! {
				_ = refresh.tick() => self.refresh_stats().await,
				_ = cleanup.tick() => {
					let span = info_span!(
						target: TARGET,
						parent: None,
						"outbox.cleanup",
						otel.name = "outbox cleanup",
						otel.kind = "internal",
						{OUTBOX_DELETED_COUNT} = Empty,
					);

					async {
						self.count_yesterday(Timestamp::now()).await;
						self.clean_up().await;
					}
					.instrument(span)
					.await;
				},
			}
		}
	}

	/// Refresh the outbox stats, which the gauges report
	pub async fn refresh_stats(&self) {
		let stats: Result<OutboxStats, _> = self
			.db
			.run_flat::<_, _, _, DbInteractionError>(|ctx| stats(ctx.conn))
			.await;

		match stats {
			Ok(stats) => self.gauges.set(stats),
			Err(e) => {
				event!(
					name: "outbox.stats_failed",
					target: TARGET,
					Level::WARN,
					{ERROR_TYPE} = e.error_type(),
					"failed to count the pending outbox events: {e}",
				);
			},
		}
	}

	/// Count the events of the day before `now` (in UTC) and emit that as an
	/// event, unless it was done already
	///
	/// Two replicas may both do it, which is harmless: they count the same
	pub async fn count_yesterday(&self, now: Timestamp) {
		let Some(day) = day_to_count(now) else {
			return;
		};

		let counted = self
			.db
			.run_flat::<_, _, _, DbInteractionError>(
				move |ctx| -> DbQueryResult<()> {
					if is_day_counted(day, ctx.conn)? {
						return Ok(());
					}

					let count = count_day(day, ctx.conn)?;

					Event::builder()
						.source(EventSource::Outbox)
						.subject(day.to_string())
						.with_context(ctx)
						.occurred_now()
						.event(OutboxDayCounted { day, count })
						.build()
						.emit(ctx)?;

					Ok(())
				},
			)
			.await;

		if let Err(e) = counted {
			event!(
				name: "outbox.count_failed",
				target: TARGET,
				Level::WARN,
				{ERROR_TYPE} = e.error_type(),
				"failed to count the outbox events of {day}: {e}",
			);
		}
	}

	/// Delete the events published before [`RETENTION`], in chunks
	pub async fn clean_up(&self) {
		let cutoff = Timestamp::now() - RETENTION;
		let mut deleted = 0;

		let result = loop {
			let chunk = self
				.db
				.run_flat::<_, _, _, DbInteractionError>(move |ctx| {
					delete_published_before(cutoff, CLEANUP_CHUNK, ctx.conn)
				})
				.await;

			match chunk {
				Ok(count) => {
					deleted += count;

					if usize::try_from(CLEANUP_CHUNK)
						.is_ok_and(|chunk| count < chunk)
					{
						break Ok(());
					}
				},
				Err(e) => break Err(e),
			}
		};

		Span::current().record(OUTBOX_DELETED_COUNT, deleted);

		if deleted > 0 {
			event!(
				name: "outbox.cleaned",
				target: TARGET,
				Level::INFO,
				{OUTBOX_DELETED_COUNT} = deleted,
				"deleted {deleted} outbox events published before {cutoff}",
			);
		}

		if let Err(e) = result {
			event!(
				name: "outbox.cleanup_failed",
				target: TARGET,
				Level::WARN,
				{ERROR_TYPE} = e.error_type(),
				"failed to delete old outbox events: {e}",
			);
		}
	}
}

/// Log a refused event, as an error if it is given up on
fn log_refusal(refusal: &EventPublishRefusal, outcome: RefusalOutcome) {
	let EventPublishRefusal { id, ty, error_type, error, span, .. } = refusal;
	let attempt = refusal.attempt();

	span.in_scope(|| {
		match outcome {
			RefusalOutcome::GiveUp => {
				event!(
					name: "outbox.event_failed",
					target: TARGET,
					Level::ERROR,
					{CLOUDEVENTS_EVENT_ID} = %id,
					{CLOUDEVENTS_EVENT_TYPE} = ty,
					{OUTBOX_ATTEMPTS} = attempt,
					{ERROR_TYPE} = error_type,
					"gave up on outbox event {id} of type {ty} after {attempt} \
					 attempts: {error}",
				);
			},
			RefusalOutcome::Retry { .. } => {
				event!(
					name: "outbox.event_refused",
					target: TARGET,
					Level::WARN,
					{CLOUDEVENTS_EVENT_ID} = %id,
					{CLOUDEVENTS_EVENT_TYPE} = ty,
					{OUTBOX_ATTEMPTS} = attempt,
					{ERROR_TYPE} = error_type,
					"outbox event {id} of type {ty} was not published, it is \
					 tried again: {error}",
				);
			},
		}
	});
}

/// The span the event was produced in, to publish it in that trace
fn parent_of(event: &Event) -> SpanContext {
	event
		.traceparent
		.as_deref()
		.and_then(parse_traceparent)
		.unwrap_or_else(SpanContext::empty_context)
}

/// Why an event can't be published
#[derive(Debug, Error)]
enum MessageError {
	#[error("not a valid CloudEvent: {0}")]
	Invalid(#[from] cloudevents::event::EventBuilderError),
	#[error("could not be serialized: {0}")]
	Serialize(#[from] serde_json::Error),
}

/// The message of an event: its `CloudEvent` in structured mode
fn build_message(
	event: Event,
	exchange: &str,
	routing_key: &str,
	producer: &str,
) -> Result<OutgoingMessage, MessageError> {
	let id = event.id.to_string();
	let ty = event.ty.clone();
	let timestamp = u64::try_from(event.occurred_at.as_second()).unwrap_or(0);

	let payload = serde_json::to_vec(&event.into_cloudevent(producer)?)?;

	let message = OutgoingMessage::new(routing_key, payload)
		.with_exchange(exchange)
		.with_properties(|properties| {
			properties
				.with_content_type(ShortString::from(CONTENT_TYPE))
				.with_message_id(ShortString::from(id.as_str()))
				.with_timestamp(timestamp)
		})
		.with_defaults()
		.with_span_attribute(CLOUDEVENTS_EVENT_ID, id)
		.with_span_attribute(CLOUDEVENTS_EVENT_TYPE, ty);

	Ok(message)
}

/// How long to wait before trying an event again that was tried `attempts`
/// times before: 1 s, doubling every attempt, up to [`MAX_RETRY_DELAY`]
fn retry_delay(attempts: i32) -> SignedDuration {
	let exponent = u32::try_from(attempts).unwrap_or(0);
	let seconds = 2_i64.saturating_pow(exponent);

	SignedDuration::from_secs(seconds).min(MAX_RETRY_DELAY)
}

/// The day whose events should have been counted by `now`: the last one that
/// ended at least [`COUNT_DELAY`] ago
fn day_to_count(now: Timestamp) -> Option<Date> {
	let last_ended = now - COUNT_DELAY;

	last_ended.to_zoned_datetime(TimeZone::UTC).date().yesterday().ok()
}

#[cfg(test)]
mod tests {
	use jiff::civil::date;
	use serde_json::json;
	use uuid::Uuid;

	use super::*;

	fn event(actor_type: &str) -> Event {
		Event {
			id:          EventId(Uuid::now_v7()),
			source:      String::from("reservation"),
			ty:          String::from("com.blokmap.reservation.created"),
			subject:     Some(String::from("42")),
			actor_type:  actor_type.to_owned(),
			actor_id:    None,
			actor_name:  None,
			occurred_at: Timestamp::from_second(1_800_000_000).unwrap(),
			traceparent: Some(String::from(
				"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
			)),
			eventparent: None,
			eventroot:   None,
			data:        json!({ "profileId": 1 }),
		}
	}

	#[test]
	fn retries_back_off_up_to_five_minutes() {
		let delays: Vec<i64> =
			(0..12).map(|attempts| retry_delay(attempts).as_secs()).collect();

		assert_eq!(delays, [1, 2, 4, 8, 16, 32, 64, 128, 256, 300, 300, 300]);

		// Nonsense counts don't overflow
		assert_eq!(retry_delay(-1).as_secs(), 1);
		assert_eq!(retry_delay(i32::MAX).as_secs(), 300);
	}

	#[test]
	fn events_are_given_up_on_at_the_tenth_attempt() {
		let now = Timestamp::now();
		let outcome = |attempts: i32| {
			EventPublishRefusal::new(
				EventId(Uuid::nil()),
				String::from("type"),
				attempts,
				"error",
				"refused",
			)
			.outcome(now)
		};

		assert_eq!(
			outcome(0),
			RefusalOutcome::Retry { at: now + SignedDuration::from_secs(1) }
		);
		assert!(matches!(
			outcome(MAX_ATTEMPTS - 2),
			RefusalOutcome::Retry { .. }
		));
		assert_eq!(outcome(MAX_ATTEMPTS - 1), RefusalOutcome::GiveUp);
		assert_eq!(outcome(i32::MAX), RefusalOutcome::GiveUp);
	}

	#[test]
	fn messages_carry_the_cloudevent_routed_by_type() {
		let event = event("anonymous");
		let id = event.id.to_string();

		let ty = event.ty.clone();

		let message = build_message(event, "events", &ty, "core").unwrap();

		assert_eq!(message.exchange(), "events");
		assert_eq!(message.routing_key(), "com.blokmap.reservation.created");
		assert!(message.is_mandatory());
		assert_eq!(message.message_id(), Some(id.as_str()));

		let properties = message.properties();
		assert_eq!(
			properties.content_type().as_ref().map(ShortString::as_str),
			Some(CONTENT_TYPE)
		);
		assert_eq!(*properties.timestamp(), Some(1_800_000_000));
		assert_eq!(*properties.delivery_mode(), Some(2));

		let body: serde_json::Value =
			serde_json::from_slice(message.payload()).unwrap();
		assert_eq!(body["specversion"], "1.0");
		assert_eq!(body["id"], id);
		assert_eq!(body["type"], "com.blokmap.reservation.created");
		assert_eq!(body["source"], "reservation");
		assert_eq!(body["subject"], "42");
		assert_eq!(body["producer"], "core");
		assert_eq!(body["actortype"], "anonymous");
		assert!(body.get("actorid").is_none());
		assert_eq!(
			body["traceparent"],
			"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
		);
		assert_eq!(body["datacontenttype"], "application/json");
		assert_eq!(body["data"], json!({ "profileId": 1 }));
	}

	#[test]
	fn events_are_published_in_the_trace_they_were_produced_in() {
		let event = event("user");
		let parent = parent_of(&event);

		assert!(parent.is_valid());
		assert!(parent.is_remote());
		assert_eq!(
			parent.trace_id().to_string(),
			"4bf92f3577b34da6a3ce929d0e0e4736"
		);

		let without = Event { traceparent: None, ..event };
		assert!(!parent_of(&without).is_valid());
	}

	#[test]
	fn days_are_counted_an_hour_after_they_end() {
		let day_at = |now: &str| day_to_count(now.parse().unwrap()).unwrap();

		assert_eq!(day_at("2027-01-15T00:59:59Z"), date(2027, 1, 13));
		assert_eq!(day_at("2027-01-15T01:00:00Z"), date(2027, 1, 14));
		assert_eq!(day_at("2027-01-15T23:00:00Z"), date(2027, 1, 14));
	}
}
