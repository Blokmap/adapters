//! Event state carried by a [`DbCtx`](crate::DbCtx)
//!
//! - The event that caused the current operation (`eventparent`) and the
//!   outermost event of its chain (`eventroot`), set by
//!   [`DbCtx::with_parent`](crate::DbCtx::with_parent)
//! - The events emitted so far, logged by
//!   [`ScopedDbClient::run`](crate::ScopedDbClient::run) once committed
//! - [`event_notifier`], which wakes the outbox relay once events are committed

use tokio::sync::Notify;

use crate::EventId;

/// Notified whenever an operation of this process committed events, so the
/// outbox relay publishes them right away
static EVENT_NOTIFIER: Notify = Notify::const_new();

/// Notified whenever an operation of this process committed events into
/// the outbox
///
/// A notification while nobody waits is kept for the next waiter, so none is
/// lost. Events committed by other processes don't notify it.
#[inline]
#[must_use]
pub fn event_notifier() -> &'static Notify { &EVENT_NOTIFIER }

/// An event collected on a [`DbCtx`](crate::DbCtx)
///
/// Implemented by the event model, which can't be named here as it depends on
/// this crate
pub trait CollectedEvent: Send + 'static {
	/// The unique ID of the event
	fn id(&self) -> EventId;

	/// Emit the audit log line for the event
	fn log(&self);
}

/// The previous `(eventparent, eventroot)`, to restore after a scope
pub(crate) type PreviousScope = (Option<EventId>, Option<EventId>);

/// The event state of a [`DbCtx`](crate::DbCtx)
#[derive(Default)]
pub(crate) struct EventScope {
	parent: Option<EventId>,
	root:   Option<EventId>,
	events: Vec<Box<dyn CollectedEvent>>,
}

impl EventScope {
	/// The event that caused the current operation
	#[inline]
	pub(crate) const fn parent(&self) -> Option<EventId> { self.parent }

	/// The outermost event of the current chain
	#[inline]
	pub(crate) const fn root(&self) -> Option<EventId> { self.root }

	/// A scope for a transaction: the same parent and root, but its own
	/// events so they can be dropped on a rollback
	#[inline]
	pub(crate) fn child(&self) -> Self {
		Self { parent: self.parent, root: self.root, events: Vec::new() }
	}

	/// Make `id` the parent of every event from now on, and the root if there
	/// is none yet
	#[inline]
	pub(crate) fn enter(&mut self, id: EventId) -> PreviousScope {
		let previous = (self.parent, self.root);

		self.parent = Some(id);
		self.root = self.root.or(Some(id));

		previous
	}

	/// Undo an [`enter`](Self::enter)
	#[inline]
	pub(crate) fn restore(&mut self, (parent, root): PreviousScope) {
		self.parent = parent;
		self.root = root;
	}

	/// Collect an emitted event
	#[inline]
	pub(crate) fn collect(&mut self, event: Box<dyn CollectedEvent>) {
		self.events.push(event);
	}

	/// Add the events of a committed [`child`](Self::child) scope
	#[inline]
	pub(crate) fn absorb(&mut self, events: Vec<Box<dyn CollectedEvent>>) {
		self.events.extend(events);
	}

	/// Take the collected events out of the scope
	#[inline]
	pub(crate) fn take_events(&mut self) -> Vec<Box<dyn CollectedEvent>> {
		std::mem::take(&mut self.events)
	}
}

#[cfg(test)]
mod tests {
	use uuid::Uuid;

	use super::*;

	struct TestEvent(EventId);

	impl CollectedEvent for TestEvent {
		fn id(&self) -> EventId { self.0 }

		fn log(&self) {}
	}

	fn ids(events: &[Box<dyn CollectedEvent>]) -> Vec<EventId> {
		events.iter().map(|e| e.id()).collect()
	}

	#[test]
	fn nested_scopes_restore_their_parent_and_keep_the_outermost_root() {
		let (location, zone, image) = (
			EventId(Uuid::now_v7()),
			EventId(Uuid::now_v7()),
			EventId(Uuid::now_v7()),
		);
		let mut scope = EventScope::default();

		let outer = scope.enter(location);
		assert_eq!(
			(scope.parent(), scope.root()),
			(Some(location), Some(location))
		);

		let middle = scope.enter(zone);
		assert_eq!(
			(scope.parent(), scope.root()),
			(Some(zone), Some(location))
		);

		let inner = scope.enter(image);
		assert_eq!(
			(scope.parent(), scope.root()),
			(Some(image), Some(location))
		);

		scope.restore(inner);
		assert_eq!(
			(scope.parent(), scope.root()),
			(Some(zone), Some(location))
		);

		scope.restore(middle);
		assert_eq!(
			(scope.parent(), scope.root()),
			(Some(location), Some(location))
		);

		scope.restore(outer);
		assert_eq!((scope.parent(), scope.root()), (None, None));
	}

	#[test]
	fn child_scopes_inherit_the_chain_but_not_the_events() {
		let (parent, event) =
			(EventId(Uuid::now_v7()), EventId(Uuid::now_v7()));
		let mut scope = EventScope::default();
		scope.enter(parent);
		scope.collect(Box::new(TestEvent(event)));

		let mut child = scope.child();

		assert_eq!(
			(child.parent(), child.root()),
			(Some(parent), Some(parent))
		);
		assert!(child.take_events().is_empty());
	}

	#[test]
	fn absorbed_events_keep_their_order() {
		let (a, b, c) = (
			EventId(Uuid::now_v7()),
			EventId(Uuid::now_v7()),
			EventId(Uuid::now_v7()),
		);
		let mut scope = EventScope::default();
		scope.collect(Box::new(TestEvent(a)));

		let mut child = scope.child();
		child.collect(Box::new(TestEvent(b)));
		child.collect(Box::new(TestEvent(c)));
		scope.absorb(child.take_events());

		assert_eq!(ids(&scope.take_events()), [a, b, c]);
		assert!(scope.take_events().is_empty());
	}
}
