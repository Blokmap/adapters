//! The bounded in-memory queue between the senders of a publisher and the
//! publisher itself
//!
//! Messages stay in it until the broker confirms them, so they survive a
//! connection loss: a batch that could not be published goes back to the
//! front, in order. A message the broker refused waits aside until it may be
//! retried, so it doesn't hold up the others. Its capacity counts those
//! waiting and in flight too, so the messages the publisher holds never
//! exceed it.

use std::collections::VecDeque;
use std::future::pending;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use opentelemetry::trace::SpanContext;
use tokio::sync::Notify;
use tokio::time::{Instant, sleep_until};

use crate::error::PublishError;
use crate::publisher::OutgoingMessage;

/// A queued message, with what its publish span needs
#[derive(Debug)]
pub(crate) struct RMQMessageEnvelope {
	pub(crate) message:     OutgoingMessage,
	/// The span that was current when it was published, the parent of its
	/// publish span. Not the span itself: holding on to that would keep it
	/// from ending until the message is sent.
	pub(crate) parent:      SpanContext,
	pub(crate) enqueued_at: Instant,
	/// How often the broker refused it so far
	pub(crate) refusals:    u32,
	/// Set when the broker refused it: it waits until then before it is
	/// published again. Cleared once it is taken.
	pub(crate) retry_at:    Option<Instant>,
}

impl RMQMessageEnvelope {
	pub(crate) fn new(message: OutgoingMessage, parent: SpanContext) -> Self {
		Self {
			message,
			parent,
			enqueued_at: Instant::now(),
			refusals: 0,
			retry_at: None,
		}
	}
}

/// A bounded in-memory queue between senders and their publisher
#[derive(Debug)]
pub(crate) struct Queue {
	state:    Mutex<QueueState>,
	/// Wakes the publisher for a new message, or when the queue closes
	notify:   Notify,
	capacity: usize,
}

#[derive(Debug, Default)]
struct QueueState {
	/// Ring buffer of messages that the publisher needs to send out
	messages:         VecDeque<RMQMessageEnvelope>,
	/// Refused messages waiting for their `retry_at`
	delayed:          Vec<RMQMessageEnvelope>,
	/// Taken by the publisher but not settled yet
	in_flight:        usize,
	/// When the oldest message in flight was queued
	oldest_in_flight: Option<Instant>,
	is_closed:        bool,
}

impl QueueState {
	fn len(&self) -> usize {
		self.messages.len() + self.delayed.len() + self.in_flight
	}

	/// Take up to `max` messages that may be published now: the delayed ones
	/// that are due first, then from the front of the ring
	///
	/// Once closed, the delayed messages get their last tries right away
	fn take_ready(
		&mut self,
		max: usize,
		now: Instant,
	) -> Vec<RMQMessageEnvelope> {
		let is_closed = self.is_closed;

		let mut batch: Vec<RMQMessageEnvelope> = self
			.delayed
			.extract_if(.., |envelope| {
				is_closed || envelope.retry_at.is_none_or(|at| at <= now)
			})
			.take(max)
			.map(|mut envelope| {
				envelope.retry_at = None;
				envelope
			})
			.collect();

		let from_ring = (max - batch.len()).min(self.messages.len());
		batch.extend(self.messages.drain(..from_ring));

		self.oldest_in_flight = batch
			.iter()
			.map(|envelope| envelope.enqueued_at)
			.chain(self.oldest_in_flight)
			.min();
		self.in_flight += batch.len();

		batch
	}

	/// When the first delayed message is due
	fn next_retry(&self) -> Option<Instant> {
		self.delayed.iter().filter_map(|envelope| envelope.retry_at).min()
	}
}

impl Queue {
	pub(crate) fn new(capacity: usize) -> Self {
		Self {
			state:    Mutex::default(),
			notify:   Notify::new(),
			capacity: capacity.max(1),
		}
	}

	/// Get a lock on the inner queue state
	///
	/// Every operation leaves the state consistent before it can panic, so a
	/// poisoned lock is still usable
	fn state(&self) -> MutexGuard<'_, QueueState> {
		self.state.lock().unwrap_or_else(PoisonError::into_inner)
	}

	/// Queue a message, unless the queue is full or closed
	pub(crate) fn push(
		&self,
		envelope: RMQMessageEnvelope,
	) -> Result<(), PublishError> {
		let mut state = self.state();

		if state.is_closed {
			return Err(PublishError::ShutDown);
		}

		if state.len() >= self.capacity {
			return Err(PublishError::QueueFull);
		}

		state.messages.push_back(envelope);
		drop(state);

		self.notify.notify_one();

		Ok(())
	}

	/// Take up to `max` messages, refused ones that are due first, waiting
	/// for one if none may be published yet. They are in flight until
	/// [settled](Self::settle).
	///
	/// Returns [`None`] once the queue is closed and empty. Cancel safe, for a
	/// single taker.
	pub(crate) async fn take_batch(
		&self,
		max: usize,
	) -> Option<Vec<RMQMessageEnvelope>> {
		loop {
			let next_retry = {
				let mut state = self.state();
				let batch = state.take_ready(max.max(1), Instant::now());

				if !batch.is_empty() {
					return Some(batch);
				}

				// Closed, there is nothing left to wait for
				if state.is_closed {
					return None;
				}

				state.next_retry()
			};

			let retry_due = async {
				match next_retry {
					Some(at) => sleep_until(at).await,
					None => pending().await,
				}
			};

			// A push since the lock was released left a permit
			tokio::select! {
				() = self.notify.notified() => {},
				() = retry_due => {},
			}
		}
	}

	/// Settle the messages in flight: `done` of them are gone (confirmed or
	/// dropped), `retry` go back to the front of the queue in order, or wait
	/// aside if they have a [`retry_at`](RMQMessageEnvelope::retry_at)
	pub(crate) fn settle(&self, done: usize, retry: Vec<RMQMessageEnvelope>) {
		let mut state = self.state();

		state.in_flight = state.in_flight.saturating_sub(done + retry.len());

		let (delayed, unsent): (Vec<_>, Vec<_>) =
			retry.into_iter().partition(|envelope| envelope.retry_at.is_some());

		state.delayed.extend(delayed);

		for envelope in unsent.into_iter().rev() {
			state.messages.push_front(envelope);
		}

		if state.in_flight == 0 {
			state.oldest_in_flight = None;
		}
	}

	/// Refuse new messages. The publisher still gets those queued, then
	/// [`None`].
	pub(crate) fn close(&self) {
		self.state().is_closed = true;
		self.notify.notify_one();
	}

	/// Close the queue and take everything that is left, in flight or not
	///
	/// # Returns
	/// How many messages there were
	pub(crate) fn close_and_drain(&self) -> usize {
		let mut state = self.state();

		state.is_closed = true;

		let count = state.len();
		state.messages.clear();
		state.delayed.clear();
		state.in_flight = 0;
		state.oldest_in_flight = None;

		count
	}

	/// The messages queued, waiting to be retried or in flight
	pub(crate) fn len(&self) -> usize { self.state().len() }

	/// The capacity of the queue
	pub(crate) fn capacity(&self) -> usize { self.capacity }

	/// How long the oldest message that isn't confirmed yet has been waiting,
	/// zero if there is none
	pub(crate) fn oldest_age(&self, now: Instant) -> Duration {
		let state = self.state();

		// The ring is in queueing order, the delayed messages are not
		let queued = state.messages.front().into_iter().chain(&state.delayed);
		let oldest = queued
			.map(|envelope| envelope.enqueued_at)
			.chain(state.oldest_in_flight)
			.min();

		oldest.map_or(Duration::ZERO, |oldest| {
			now.saturating_duration_since(oldest)
		})
	}
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;

	use futures::FutureExt;

	use super::*;

	fn envelope(key: &str) -> RMQMessageEnvelope {
		RMQMessageEnvelope::new(
			OutgoingMessage::new(key, vec![]),
			SpanContext::NONE,
		)
	}

	fn keys(batch: &[RMQMessageEnvelope]) -> Vec<&str> {
		batch.iter().map(|envelope| envelope.message.routing_key()).collect()
	}

	#[tokio::test]
	async fn capacity_counts_messages_in_flight() {
		let queue = Queue::new(2);

		queue.push(envelope("a")).unwrap();
		queue.push(envelope("b")).unwrap();
		assert_eq!(queue.push(envelope("c")), Err(PublishError::QueueFull));

		let batch = queue.take_batch(1).await.unwrap();
		assert_eq!(keys(&batch), ["a"]);
		assert_eq!(queue.len(), 2);
		assert_eq!(queue.push(envelope("c")), Err(PublishError::QueueFull));

		queue.settle(1, vec![]);
		assert_eq!(queue.len(), 1);
		queue.push(envelope("c")).unwrap();
	}

	#[tokio::test]
	async fn retried_messages_go_back_to_the_front_in_order() {
		let queue = Queue::new(10);

		for key in ["a", "b", "c", "d"] {
			queue.push(envelope(key)).unwrap();
		}

		let mut batch = queue.take_batch(3).await.unwrap();
		assert_eq!(keys(&batch), ["a", "b", "c"]);

		// "a" was confirmed, the others failed
		batch.remove(0);
		queue.settle(1, batch);

		let batch = queue.take_batch(10).await.unwrap();
		assert_eq!(keys(&batch), ["b", "c", "d"]);
	}

	#[tokio::test]
	async fn a_closed_queue_still_hands_out_what_it_has() {
		let queue = Queue::new(10);
		queue.push(envelope("a")).unwrap();

		queue.close();

		assert_eq!(queue.push(envelope("b")), Err(PublishError::ShutDown));
		assert_eq!(keys(&queue.take_batch(10).await.unwrap()), ["a"]);
		queue.settle(1, vec![]);
		assert!(queue.take_batch(10).await.is_none());
	}

	#[tokio::test]
	async fn draining_counts_messages_in_flight() {
		let queue = Queue::new(10);
		queue.push(envelope("a")).unwrap();
		queue.push(envelope("b")).unwrap();
		let _batch = queue.take_batch(1).await.unwrap();

		assert_eq!(queue.close_and_drain(), 2);
		assert_eq!(queue.len(), 0);
		assert_eq!(queue.push(envelope("c")), Err(PublishError::ShutDown));
	}

	#[tokio::test]
	async fn taking_waits_for_a_message() {
		let queue = Arc::new(Queue::new(10));

		// Cancel safe: a dropped take loses nothing
		assert!(queue.take_batch(10).now_or_never().is_none());

		let taker = tokio::spawn({
			let queue = queue.clone();
			async move { queue.take_batch(10).await }
		});
		tokio::task::yield_now().await;

		queue.push(envelope("a")).unwrap();

		let batch = taker.await.unwrap().unwrap();
		assert_eq!(keys(&batch), ["a"]);
	}

	#[tokio::test]
	async fn closing_wakes_the_taker() {
		let queue = Arc::new(Queue::new(10));

		let taker = tokio::spawn({
			let queue = queue.clone();
			async move { queue.take_batch(10).await }
		});
		tokio::task::yield_now().await;

		queue.close();

		assert!(taker.await.unwrap().is_none());
	}

	#[tokio::test(start_paused = true)]
	async fn the_oldest_age_includes_messages_in_flight() {
		let queue = Queue::new(10);
		assert_eq!(queue.oldest_age(Instant::now()), Duration::ZERO);

		queue.push(envelope("a")).unwrap();
		tokio::time::advance(Duration::from_secs(5)).await;
		queue.push(envelope("b")).unwrap();
		tokio::time::advance(Duration::from_secs(5)).await;

		let batch = queue.take_batch(1).await.unwrap();
		assert_eq!(queue.oldest_age(Instant::now()), Duration::from_secs(10));

		queue.settle(1, vec![]);
		drop(batch);
		assert_eq!(queue.oldest_age(Instant::now()), Duration::from_secs(5));
	}

	/// Take one message and settle it as refused, to be retried after `delay`
	async fn refuse_next(queue: &Queue, delay: Duration) {
		let mut batch = queue.take_batch(1).await.unwrap();
		batch[0].retry_at = Some(Instant::now() + delay);

		queue.settle(0, batch);
	}

	#[tokio::test(start_paused = true)]
	async fn refused_messages_wait_while_others_go_ahead() {
		let queue = Queue::new(10);
		queue.push(envelope("a")).unwrap();
		queue.push(envelope("b")).unwrap();

		refuse_next(&queue, Duration::from_secs(5)).await;
		assert_eq!(queue.len(), 2);

		let started = Instant::now();
		assert_eq!(keys(&queue.take_batch(10).await.unwrap()), ["b"]);
		queue.settle(1, vec![]);

		// Still counted while it waits
		assert_eq!(queue.len(), 1);
		tokio::time::advance(Duration::from_secs(1)).await;
		assert_eq!(queue.oldest_age(Instant::now()), Duration::from_secs(1));

		// Others keep going until it is due
		queue.push(envelope("c")).unwrap();
		assert_eq!(keys(&queue.take_batch(10).await.unwrap()), ["c"]);
		queue.settle(1, vec![]);

		assert_eq!(keys(&queue.take_batch(10).await.unwrap()), ["a"]);
		assert_eq!(started.elapsed(), Duration::from_secs(5));
		queue.settle(1, vec![]);
		assert_eq!(queue.len(), 0);
	}

	#[tokio::test(start_paused = true)]
	async fn due_refused_messages_go_first() {
		let queue = Queue::new(10);
		queue.push(envelope("a")).unwrap();

		refuse_next(&queue, Duration::from_secs(5)).await;
		queue.push(envelope("b")).unwrap();
		tokio::time::advance(Duration::from_secs(5)).await;

		assert_eq!(keys(&queue.take_batch(10).await.unwrap()), ["a", "b"]);
	}

	#[tokio::test(start_paused = true)]
	async fn closing_retries_refused_messages_right_away() {
		let queue = Queue::new(10);
		queue.push(envelope("a")).unwrap();

		refuse_next(&queue, Duration::from_secs(5)).await;
		queue.close();

		let started = Instant::now();
		assert_eq!(keys(&queue.take_batch(10).await.unwrap()), ["a"]);
		assert_eq!(started.elapsed(), Duration::ZERO);
	}
}
