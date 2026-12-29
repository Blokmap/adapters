use std::marker::PhantomData;

use db::{Actor, DbCtx, EventId};
use jiff::Timestamp;
use serde_json::Value;
use uuid::Uuid;

use crate::{BlokmapEvent, Event, EventSource};

pub struct EventBuilder<S: EventEnvelopeBuilderState> {
	id:          EventId,
	source:      Option<String>,
	ty:          Option<String>,
	subject:     Option<String>,
	actor_type:  String,
	actor_id:    Option<Uuid>,
	actor_name:  Option<String>,
	occured_at:  Option<Timestamp>,
	traceparent: Option<String>,
	eventparent: Option<EventId>,
	eventroot:   Option<EventId>,
	data:        Option<Value>,

	state: PhantomData<S>,
}

pub trait EventEnvelopeBuilderState {}

pub struct Empty;
pub struct HasSource;
pub struct HasEvent;
pub struct HasSourceEvent;

impl EventEnvelopeBuilderState for Empty {}
impl EventEnvelopeBuilderState for HasSource {}
impl EventEnvelopeBuilderState for HasEvent {}
impl EventEnvelopeBuilderState for HasSourceEvent {}

impl<S: EventEnvelopeBuilderState> EventBuilder<S> {
	#[inline]
	#[must_use]
	pub fn new() -> EventBuilder<Empty> {
		let default_actor = Actor::Anonymous;
		let (actor_type, actor_id, actor_name) = default_actor.to_columns();

		EventBuilder {
			id: EventId(Uuid::now_v7()),
			source: None,
			ty: None,
			subject: None,
			actor_type: actor_type.to_owned(),
			actor_id,
			actor_name: actor_name.map(ToOwned::to_owned),
			occured_at: None,
			traceparent: None,
			eventparent: None,
			eventroot: None,
			data: None,
			state: PhantomData,
		}
	}

	/// Get the [`EventId`] that will be associated with this event once its
	/// built
	///
	/// Used to construct child events that depend on a parent which can't be
	/// completed yet
	#[inline]
	#[must_use]
	pub fn id(&self) -> EventId { self.id }

	/// The subject of the event in the context of [`Self::source`]
	///
	/// eg.
	/// - `67e55044-10b1-426f-9247-bb680e5fe0c8`
	/// - `123`
	#[inline]
	#[must_use]
	pub fn subject(self, subject: impl Into<String>) -> Self {
		Self {
			id:          self.id,
			source:      self.source,
			ty:          self.ty,
			subject:     Some(subject.into()),
			actor_type:  self.actor_type,
			actor_id:    self.actor_id,
			actor_name:  self.actor_name,
			occured_at:  self.occured_at,
			traceparent: self.traceparent,
			eventparent: self.eventparent,
			eventroot:   self.eventroot,
			data:        self.data,
			state:       PhantomData,
		}
	}

	/// ID of the entity that caused this event, [`None`] if system
	#[inline]
	#[must_use]
	pub fn actor(self, actor: &Actor) -> Self {
		let (actor_type, actor_id, actor_name) = actor.to_columns();

		Self {
			id: self.id,
			source: self.source,
			ty: self.ty,
			subject: self.subject,
			actor_type: actor_type.to_owned(),
			actor_id,
			actor_name: actor_name.map(ToOwned::to_owned),
			occured_at: self.occured_at,
			traceparent: self.traceparent,
			eventparent: self.eventparent,
			eventroot: self.eventroot,
			data: self.data,
			state: PhantomData,
		}
	}

	/// The time this event occured
	#[inline]
	#[must_use]
	pub fn occurred_at(self, occured_at: Timestamp) -> Self {
		Self {
			id:          self.id,
			source:      self.source,
			ty:          self.ty,
			subject:     self.subject,
			actor_type:  self.actor_type,
			actor_id:    self.actor_id,
			actor_name:  self.actor_name,
			occured_at:  Some(occured_at),
			traceparent: self.traceparent,
			eventparent: self.eventparent,
			eventroot:   self.eventroot,
			data:        self.data,
			state:       PhantomData,
		}
	}

	/// Sets [`Self::occurred_at`] to the current datetime
	#[inline]
	#[must_use]
	pub fn occurred_now(self) -> Self { self.occurred_at(Timestamp::now()) }

	/// The ID of the trace in which this event was produced (if any)
	#[inline]
	#[must_use]
	pub fn traceparent(self, traceparent: Option<impl Into<String>>) -> Self {
		Self {
			id:          self.id,
			source:      self.source,
			ty:          self.ty,
			subject:     self.subject,
			actor_type:  self.actor_type,
			actor_id:    self.actor_id,
			actor_name:  self.actor_name,
			occured_at:  self.occured_at,
			traceparent: traceparent.map(Into::into),
			eventparent: self.eventparent,
			eventroot:   self.eventroot,
			data:        self.data,
			state:       PhantomData,
		}
	}

	/// The ID of the event that caused this event (if any)
	#[inline]
	#[must_use]
	pub fn eventparent(self, eventparent: Option<EventId>) -> Self {
		Self {
			id: self.id,
			source: self.source,
			ty: self.ty,
			subject: self.subject,
			actor_type: self.actor_type,
			actor_id: self.actor_id,
			actor_name: self.actor_name,
			occured_at: self.occured_at,
			traceparent: self.traceparent,
			eventparent,
			eventroot: self.eventroot,
			data: self.data,
			state: PhantomData,
		}
	}

	/// The ID of the root event that caused this event-chain (if any)
	#[inline]
	#[must_use]
	pub fn eventroot(self, eventroot: Option<EventId>) -> Self {
		Self {
			id: self.id,
			source: self.source,
			ty: self.ty,
			subject: self.subject,
			actor_type: self.actor_type,
			actor_id: self.actor_id,
			actor_name: self.actor_name,
			occured_at: self.occured_at,
			traceparent: self.traceparent,
			eventparent: self.eventparent,
			eventroot,
			data: self.data,
			state: PhantomData,
		}
	}

	/// Read relevant data from the given [`DbCtx`]:
	/// - actor
	/// - traceparent
	/// - eventparent
	/// - eventroot
	#[inline]
	#[must_use]
	pub fn with_context(self, ctx: &DbCtx<'_>) -> Self {
		self.actor(&ctx.actor)
			.traceparent(ctx.traceparent)
			.eventparent(ctx.eventparent())
			.eventroot(ctx.eventroot())
	}
}

impl EventBuilder<Empty> {
	/// The source entity of this event
	///
	/// eg.
	/// - `location`
	/// - `zone`
	#[inline]
	#[must_use]
	pub fn source(self, source: EventSource) -> EventBuilder<HasSource> {
		EventBuilder {
			id:          self.id,
			source:      Some(source.to_string()),
			ty:          self.ty,
			subject:     self.subject,
			actor_type:  self.actor_type,
			actor_id:    self.actor_id,
			actor_name:  self.actor_name,
			occured_at:  self.occured_at,
			traceparent: self.traceparent,
			eventparent: self.eventparent,
			eventroot:   self.eventroot,
			data:        self.data,
			state:       PhantomData,
		}
	}

	/// The source entity of this event, as a raw string
	///
	/// eg.
	/// - `location`
	/// - `zone`
	#[inline]
	#[must_use]
	pub fn source_str(
		self,
		source: impl Into<String>,
	) -> EventBuilder<HasSource> {
		EventBuilder {
			id:          self.id,
			source:      Some(source.into()),
			ty:          self.ty,
			subject:     self.subject,
			actor_type:  self.actor_type,
			actor_id:    self.actor_id,
			actor_name:  self.actor_name,
			occured_at:  self.occured_at,
			traceparent: self.traceparent,
			eventparent: self.eventparent,
			eventroot:   self.eventroot,
			data:        self.data,
			state:       PhantomData,
		}
	}

	/// The payload of this event
	#[inline]
	#[must_use]
	pub fn event(
		self,
		event: impl Into<BlokmapEvent>,
	) -> EventBuilder<HasEvent> {
		let (ty, data) = event.into().split();

		EventBuilder {
			id:          self.id,
			ty:          Some(ty.to_owned()),
			source:      self.source,
			subject:     self.subject,
			actor_type:  self.actor_type,
			actor_id:    self.actor_id,
			actor_name:  self.actor_name,
			occured_at:  self.occured_at,
			traceparent: self.traceparent,
			eventparent: self.eventparent,
			eventroot:   self.eventroot,
			data:        Some(data),
			state:       PhantomData,
		}
	}
}

impl EventBuilder<HasSource> {
	/// The payload of this event
	#[inline]
	#[must_use]
	pub fn event(
		self,
		event: impl Into<BlokmapEvent>,
	) -> EventBuilder<HasSourceEvent> {
		let (ty, data) = event.into().split();

		EventBuilder {
			id:          self.id,
			source:      self.source,
			ty:          Some(ty.to_owned()),
			subject:     self.subject,
			actor_type:  self.actor_type,
			actor_id:    self.actor_id,
			actor_name:  self.actor_name,
			occured_at:  self.occured_at,
			traceparent: self.traceparent,
			eventparent: self.eventparent,
			eventroot:   self.eventroot,
			data:        Some(data),
			state:       PhantomData,
		}
	}
}

impl EventBuilder<HasEvent> {
	/// The source entity of this event
	///
	/// eg.
	/// - `location`
	/// - `zone`
	#[inline]
	#[must_use]
	pub fn source(self, source: EventSource) -> EventBuilder<HasSourceEvent> {
		EventBuilder {
			id:          self.id,
			source:      Some(source.to_string()),
			ty:          self.ty,
			subject:     self.subject,
			actor_type:  self.actor_type,
			actor_id:    self.actor_id,
			actor_name:  self.actor_name,
			occured_at:  self.occured_at,
			traceparent: self.traceparent,
			eventparent: self.eventparent,
			eventroot:   self.eventroot,
			data:        self.data,
			state:       PhantomData,
		}
	}

	/// The source entity of this event, as a raw string
	///
	/// eg.
	/// - `location`
	/// - `zone`
	#[inline]
	#[must_use]
	pub fn source_str(
		self,
		source: impl Into<String>,
	) -> EventBuilder<HasSourceEvent> {
		EventBuilder {
			id:          self.id,
			source:      Some(source.into()),
			ty:          self.ty,
			subject:     self.subject,
			actor_type:  self.actor_type,
			actor_id:    self.actor_id,
			actor_name:  self.actor_name,
			occured_at:  self.occured_at,
			traceparent: self.traceparent,
			eventparent: self.eventparent,
			eventroot:   self.eventroot,
			data:        self.data,
			state:       PhantomData,
		}
	}
}

impl EventBuilder<HasSourceEvent> {
	/// Complete the [`Event`]
	///
	/// # Panics
	/// Panics if i fucked up the typestate
	#[inline]
	#[must_use]
	pub fn build(self) -> Event {
		Event {
			id:          self.id,
			source:      self.source.unwrap(),
			ty:          self.ty.unwrap(),
			subject:     self.subject,
			actor_type:  self.actor_type,
			actor_id:    self.actor_id,
			actor_name:  self.actor_name,
			occurred_at: self.occured_at.unwrap_or(Timestamp::now()),
			traceparent: self.traceparent,
			eventparent: self.eventparent,
			eventroot:   self.eventroot,
			data:        self.data.unwrap(),
		}
	}
}
