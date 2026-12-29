//! The events that Blokmap's services tell each other about
//!
//! - A producer emits events in the transaction of the change they are about,
//!   with an [`EventBuilder`]. That writes them to its outbox, the
//!   `event_outbox` table, which it creates with the SQL in `outbox.sql`.
//! - Its publisher (the feature `publisher`) sends the outbox to RabbitMQ as
//!   `CloudEvent`s.
//! - A consumer [reads](parse) them back into an [`Event`] and a
//!   [`BlokmapEvent`], the typed payload.
//!
//! Every type of event is in one list, in the `payload` module, with the
//! rules for changing one.

use db::{
	DbCtx,
	DbQueryError,
	DbQueryResult,
	DbRecord,
	HasTableExt,
	InsertableRecord,
	SimplePkDbRecord,
};
use diesel::prelude::*;
use jiff::Timestamp;
use schema::event_outbox;
use serde_json::Value;
use uuid::Uuid;

mod attributes;
mod builder;
mod emit;
mod envelope;
mod payload;
#[cfg(feature = "publisher")]
pub mod publisher;
pub mod schema;
mod source;
mod trace;
mod types;

pub use attributes::*;
pub use builder::*;
pub use db::{EventId, ProfileId};
pub use envelope::*;
pub use payload::*;
pub use source::*;
pub use trace::*;
pub use types::*;

/// A raw `CloudEvents` compatible event
#[derive(
	Clone,
	Debug,
	Identifiable,
	Insertable,
	Queryable,
	QueryableByName,
	Selectable,
)]
#[diesel(table_name = event_outbox)]
pub struct Event {
	/// Unique `UUIDv7` ID of this event
	pub id:          EventId,
	/// The [source](EventSource) entity of this event
	///
	/// eg.
	/// - `location`
	/// - `zone`
	pub source:      String,
	/// The type of this event
	///
	/// eg.
	/// - `com.blokmap.reservation.created`
	/// - `com.blokmap.opening-time.updated`
	pub ty:          String,
	/// The subject of the event in the context of [`Self::source`]
	///
	/// eg.
	/// - `67e55044-10b1-426f-9247-bb680e5fe0c8`
	/// - `123`
	pub subject:     Option<String>,
	/// The type of actor causing this event
	///
	/// eg.
	/// - `user`
	/// - `system`
	pub actor_type:  String,
	/// ID of the entity that caused this event \
	/// [`None`] if system or anonymous
	pub actor_id:    Option<Uuid>,
	/// A plaintext name for the actor, only needed if [`Self::actor_type`] is
	/// `system`
	///
	/// eg.
	/// - `reservation_worker`
	pub actor_name:  Option<String>,
	/// The time this event occured
	pub occurred_at: Timestamp,
	/// The ID of the trace in which this event was produced (if any)
	pub traceparent: Option<String>,
	/// The ID of the event that caused this event (if any)
	pub eventparent: Option<EventId>,
	/// The ID of the root event that caused this event-chain (if any)
	pub eventroot:   Option<EventId>,
	/// The payload of this event
	pub data:        Value,
}

impl HasTableExt for Event {
	type Table = event_outbox::table;

	const TABLE_NAME: &'static str = "event_outbox";

	fn table() -> Self::Table { event_outbox::table }
}

impl DbRecord<event_outbox::table> for Event {}
impl SimplePkDbRecord<event_outbox::table> for Event {}
impl InsertableRecord<event_outbox::table> for Event {}

impl Event {
	/// Create an [`EventBuilder`] to construct a new [`Event`]
	///
	/// # Example
	/// ```rs
	/// let event_data = ReservationDeleted {
	///     reservation: reservation.event_ref(time.starts_at, time.ends_at),
	///     state: reservation.state,
	/// };
	///
	/// let event = Event::builder()
	///     .source(EventSource::Reservation)
	///     .subject(reservation.id.to_string())
	///     .with_context(ctx)
	///     .occurred_now()
	///     .event(event_data)
	///     .build();
	/// ```
	#[inline]
	#[must_use]
	pub fn builder() -> EventBuilder<Empty> { EventBuilder::<Empty>::new() }

	/// Insert the event into the outbox, and collect it on the context
	///
	/// Collected events are logged once the operation is done, unless the
	/// transaction they were emitted in rolled back
	#[inline]
	pub fn emit(self, ctx: &mut DbCtx<'_>) -> DbQueryResult<EventId> {
		let id = (&self).insert::<EventId>(ctx.conn)?;

		ctx.collect(Box::new(self));

		Ok(id)
	}

	/// Insert many events into the outbox in a few statements, and collect
	/// them on the context, see [`Self::emit`]
	///
	/// Emit them in a transaction to insert all or none
	#[inline]
	pub fn emit_many(
		events: Vec<Self>,
		ctx: &mut DbCtx<'_>,
	) -> DbQueryResult<Vec<EventId>> {
		let mut ids = Vec::with_capacity(events.len());

		for batch in events.chunks(EMIT_BATCH_SIZE) {
			let batch_ids: Vec<EventId> = Self::batch_insert(batch, ctx.conn)
				.map_err(DbQueryError::from)?;

			ids.extend(batch_ids);
		}

		for event in events {
			ctx.collect(Box::new(event));
		}

		Ok(ids)
	}
}

/// Events per insert statement of [`Event::emit_many`], well below the 65535
/// bind parameters of one statement
const EMIT_BATCH_SIZE: usize = 1000;
