//! Publishing a part of the outbox again, to one queue
//!
//! To repair a gap in what one consumer has, or after it restored a backup:
//! publishing to the exchange again would give every other consumer the same
//! events twice. A consumer drops those it already has by their id.

use db::{DbClient, DbInteractionError, EventId};
use error_type::ErrorType;
use jiff::Timestamp;
use lapin::options::{ConfirmSelectOptions, QueueDeclareOptions};
use lapin::types::{FieldTable, ShortString};
use lapin::{Channel, Connection, ConnectionProperties};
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
	publish_confirmed,
};
use thiserror::Error;
use tracing::{Level, event};
use uuid::Uuid;

use super::{
	ACTOR,
	BATCH_SIZE,
	TARGET,
	build_message,
	occurred_between,
	parent_of,
};

/// The default exchange, which routes a message to the queue named by its
/// routing key
const DEFAULT_EXCHANGE: &str = "";

/// Any error when publishing events again
#[derive(Debug, Error, ErrorType)]
pub enum RepublishError {
	#[error("could not read the outbox: {0}")]
	#[error_type(transparent)]
	Db(#[from] DbInteractionError),
	/// The broker can't be reached, or there is no such queue
	#[error("RabbitMQ failed: {0}")]
	#[error_type(transparent)]
	RabbitMQ(#[from] RabbitMQError),
	/// The broker didn't take an event, eg. as the queue is full
	#[error("the broker refused event {id}: {reason}")]
	#[error_type = "event_refused"]
	Refused { id: EventId, reason: &'static str },
}

impl From<lapin::Error> for RepublishError {
	#[inline]
	fn from(value: lapin::Error) -> Self { Self::RabbitMQ(value.into()) }
}

/// Publish the events of `producer` that occurred from `from` until `until`
/// (exclusive) again, only to `queue`: also those that were published before,
/// or given up on
///
/// It changes nothing in the outbox, which only has the events of the last
/// [`RETENTION`](super::RETENTION). If it fails halfway, run it again.
///
/// # Returns
/// How many events were published
///
/// # Errors
/// Errors at the first event the broker refuses, or if the database or the
/// broker fails
pub async fn republish(
	rabbitmq_url: &str,
	db: DbClient,
	producer: &str,
	queue: &str,
	from: Timestamp,
	until: Timestamp,
) -> Result<usize, RepublishError> {
	let db = db.scoped(ACTOR);

	let connection =
		Connection::connect(rabbitmq_url, ConnectionProperties::default())
			.await?;
	let channel = connection.create_channel().await?;
	channel.confirm_select(ConfirmSelectOptions::default()).await?;

	// Passive: fails if there is no such queue
	channel
		.queue_declare(
			ShortString::from(queue),
			QueueDeclareOptions {
				passive: true,
				..QueueDeclareOptions::default()
			},
			FieldTable::default(),
		)
		.await?;

	let mut published = 0;
	let mut after = EventId(Uuid::nil());

	loop {
		let events = db
			.run_flat::<_, _, _, DbInteractionError>(move |ctx| {
				occurred_between(from, until, after, BATCH_SIZE, ctx.conn)
			})
			.await?;

		let Some(last) = events.last() else {
			return Ok(published);
		};
		after = last.id;

		let mut messages = Vec::with_capacity(events.len());

		for event in events {
			let (id, ty) = (event.id, event.ty.clone());
			let parent = parent_of(&event);

			match build_message(event, DEFAULT_EXCHANGE, queue, producer) {
				Ok(message) => messages.push((id, message, parent)),
				// It was never published either
				Err(e) => {
					event!(
						name: "outbox.event_skipped",
						target: TARGET,
						Level::WARN,
						{CLOUDEVENTS_EVENT_ID} = %id,
						{CLOUDEVENTS_EVENT_TYPE} = ty,
						{ERROR_TYPE} = "invalid_event",
						"outbox event {id} of type {ty} can't be published: \
						 {e}",
					);
				},
			}
		}

		published += publish(&channel, &messages).await?;
	}
}

/// Publish a batch, and check that the broker has all of it
async fn publish(
	channel: &Channel,
	messages: &[(EventId, OutgoingMessage, SpanContext)],
) -> Result<usize, RepublishError> {
	let batch: Vec<(&OutgoingMessage, &SpanContext)> =
		messages.iter().map(|(_, message, parent)| (message, parent)).collect();
	let (deliveries, failure) = publish_confirmed(channel, &batch).await;

	if let Some(e) = failure {
		return Err(e.into());
	}

	for ((id, ..), (delivery, _)) in messages.iter().zip(deliveries) {
		if let MessageDeliveryResult::Refused(reason) = delivery {
			return Err(RepublishError::Refused { id: *id, reason });
		}
	}

	Ok(messages.len())
}
