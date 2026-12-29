//! Emitting events from database operations

use db::{CollectedEvent, EventId};

use crate::Event;

impl CollectedEvent for Event {
	#[inline]
	fn id(&self) -> EventId { self.id }

	#[inline]
	fn log(&self) { Event::log(self); }
}
