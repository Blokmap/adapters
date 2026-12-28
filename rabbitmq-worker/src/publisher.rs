//! The ready-made publishing worker: senders queue messages without
//! blocking, the [`Publisher`] sends them in batches with publisher confirms
//! and keeps them queued until the broker has them

use std::sync::Arc;

use error_type::ErrorType;
use lapin::options::{BasicPublishOptions, ConfirmSelectOptions};
use lapin::types::{ShortString, is_sendable_short_string};
use lapin::{BasicProperties, Channel, Confirmation, PublisherConfirm};
use opentelemetry::trace::{SpanContext, Status, TraceContextExt};
use opentelemetry::{Array, Context, KeyValue, StringValue, Value};
use opentelemetry_semantic_conventions::attribute::{
	ERROR_TYPE,
	MESSAGING_DESTINATION_NAME,
	MESSAGING_MESSAGE_BODY_SIZE,
	MESSAGING_MESSAGE_ID,
	MESSAGING_OPERATION_NAME,
	MESSAGING_OPERATION_TYPE,
	MESSAGING_RABBITMQ_DESTINATION_ROUTING_KEY,
	MESSAGING_SYSTEM,
	SERVER_ADDRESS,
	SERVER_PORT,
};
use serde::Serialize;
use tokio::time::Instant;
use tracing::field::Empty;
use tracing::{Level, Span};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use uuid::Uuid;

use crate::connection::BrokerTarget;
use crate::error::{PublishError, RabbitMQError, lapin_error_type};
use crate::metrics::{METRICS, SYSTEM, register_queue};
use crate::propagation::{CC_HEADER, build_cc_header, inject_ctx};
use crate::queue::{Queue, RMQMessageEnvelope};
use crate::worker::{Backoff, RmqWorker, ShutdownSignalReceiver};
use crate::{
	MAX_RECORDED_CC,
	RABBITMQ_CC_ROUTING_KEYS,
	RABBITMQ_WORKER,
	TARGET,
};

/// The most messages published before waiting for their confirms
const MAX_BATCH: usize = 64;

/// How often the broker may refuse a message (nack, or return it as
/// unroutable) before it is dropped
const MAX_REFUSALS: u32 = 10;

/// AMQP's persistent delivery mode: the broker writes the message to disk
const PERSISTENT: u8 = 2;

/// A message to publish
///
/// By default it goes to the default exchange (`""`), which routes it to the
/// queue named by its routing key, persistent and `mandatory`: the broker
/// returns it if no queue gets it, and it is published again later. When
/// queued it gets a message id (a `UUIDv7`) and a timestamp, unless it has
/// its own.
#[derive(Clone, Debug)]
pub struct OutgoingMessage {
	exchange:        String,
	routing_key:     String,
	cc:              Vec<String>,
	mandatory:       bool,
	payload:         Vec<u8>,
	properties:      BasicProperties,
	/// Extra attributes for its publish span
	span_attributes: Vec<KeyValue>,
}

impl OutgoingMessage {
	/// A message for the queue named `routing_key`, on the default exchange
	#[must_use]
	pub fn new(
		routing_key: impl Into<String>,
		payload: impl Into<Vec<u8>>,
	) -> Self {
		Self {
			exchange:        String::new(),
			routing_key:     routing_key.into(),
			cc:              vec![],
			mandatory:       true,
			payload:         payload.into(),
			properties:      BasicProperties::default(),
			span_attributes: vec![],
		}
	}

	/// A message with `value` as JSON
	pub fn json<T: Serialize + ?Sized>(
		routing_key: impl Into<String>,
		value: &T,
	) -> Result<Self, serde_json::Error> {
		let payload = serde_json::to_vec(value)?;

		Ok(Self::new(routing_key, payload).with_properties(|properties| {
			properties.with_content_type(ShortString::from("application/json"))
		}))
	}

	/// Publish to `exchange` instead of the default exchange
	#[must_use]
	pub fn with_exchange(mut self, exchange: impl Into<String>) -> Self {
		self.exchange = exchange.into();
		self
	}

	/// Also route the message with these routing keys, in the `CC` header
	/// (RabbitMQ's sender-selected distribution). Works with direct, topic
	/// and the default exchange: consumers bind just the keys they need.
	#[must_use]
	pub fn with_cc<I>(mut self, keys: I) -> Self
	where
		I: IntoIterator,
		I::Item: Into<String>,
	{
		self.cc.extend(keys.into_iter().map(Into::into));
		self
	}

	/// Whether the broker must return the message when none of its routing
	/// keys reach a queue, so it is published again later.
	///
	/// Events that may have no subscriber should turn this off.
	#[must_use]
	pub fn with_mandatory(mut self, mandatory: bool) -> Self {
		self.mandatory = mandatory;
		self
	}

	/// Change the AMQP properties, eg. to add headers or set a priority
	#[must_use]
	pub fn with_properties(
		mut self,
		change: impl FnOnce(BasicProperties) -> BasicProperties,
	) -> Self {
		self.properties = change(self.properties);
		self
	}

	/// Record an extra attribute on the message's publish span, eg. what the
	/// payload is about. Never personal data: spans are kept for days.
	#[must_use]
	pub fn with_span_attribute(
		mut self,
		key: &'static str,
		value: impl Into<Value>,
	) -> Self {
		self.span_attributes.push(KeyValue::new(key, value));
		self
	}

	#[must_use]
	pub fn exchange(&self) -> &str { &self.exchange }

	#[must_use]
	pub fn routing_key(&self) -> &str { &self.routing_key }

	#[must_use]
	pub fn cc(&self) -> &[String] { &self.cc }

	#[must_use]
	pub fn is_mandatory(&self) -> bool { self.mandatory }

	#[must_use]
	pub fn payload(&self) -> &[u8] { &self.payload }

	#[must_use]
	pub fn properties(&self) -> &BasicProperties { &self.properties }

	#[must_use]
	pub fn message_id(&self) -> Option<&str> {
		self.properties.message_id().as_ref().map(ShortString::as_str)
	}

	/// The `messaging.destination.name`: the exchange, or for the default
	/// exchange the queue it routes to
	pub(crate) fn destination(&self) -> &str {
		if self.exchange.is_empty() {
			&self.routing_key
		} else {
			&self.exchange
		}
	}

	/// Check that every name fits an AMQP short string, which can't be
	/// sent otherwise
	fn validate(&self) -> Result<(), PublishError> {
		if !is_sendable_short_string(&self.exchange) {
			return Err(PublishError::Invalid("exchange"));
		}

		if !is_sendable_short_string(&self.routing_key) {
			return Err(PublishError::Invalid("routing key"));
		}

		if !self.cc.iter().all(|key| is_sendable_short_string(key)) {
			return Err(PublishError::Invalid("CC routing key"));
		}

		Ok(())
	}

	/// Fill in the properties every message should have, keeping those
	/// already set: a message id (a `UUIDv7`), a timestamp, and persistent
	/// delivery
	///
	/// [`RmqSender::publish`] does this when it queues a message; call it
	/// before [`publish_confirmed`]
	#[must_use]
	pub fn with_defaults(mut self) -> Self {
		let mut properties = self.properties;

		if properties.message_id().is_none() {
			properties = properties
				.with_message_id(ShortString::from(Uuid::now_v7().to_string()));
		}

		if properties.timestamp().is_none() {
			let now = jiff::Timestamp::now().as_second();
			properties =
				properties.with_timestamp(u64::try_from(now).unwrap_or(0));
		}

		if properties.delivery_mode().is_none() {
			properties = properties.with_delivery_mode(PERSISTENT);
		}

		self.properties = properties;
		self
	}

	/// The properties to publish with: its own, with the `CC` header and the
	/// trace context of `cx` added to its headers
	pub(crate) fn publish_properties(&self, ctx: &Context) -> BasicProperties {
		let mut headers = self.properties.headers().clone().unwrap_or_default();

		if !self.cc.is_empty() {
			headers.insert(
				ShortString::from(CC_HEADER),
				build_cc_header(&self.cc),
			);
		}

		inject_ctx(ctx, &mut headers);

		self.properties.clone().with_headers(headers)
	}
}

/// Queues messages for a [`Publisher`]
///
/// Cheap to clone, and never blocks
#[derive(Clone, Debug)]
pub struct RmqSender {
	name:  &'static str,
	queue: Arc<Queue>,
}

impl RmqSender {
	/// Queue a message, to be published in the trace of the current span
	///
	/// A refused message is logged and counted, so callers that can't do
	/// anything about it may ignore the error.
	///
	/// # Errors
	/// Errors if the queue is full or shut down, or the message has an
	/// invalid exchange or routing key
	pub fn publish(
		&self,
		message: OutgoingMessage,
	) -> Result<(), PublishError> {
		let result = message.validate().and_then(|()| {
			let parent =
				Span::current().context().span().span_context().clone();

			self.queue
				.push(RMQMessageEnvelope::new(message.with_defaults(), parent))
		});

		if let Err(e) = result {
			event!(
				name: "rabbitmq.message_rejected",
				target: TARGET,
				Level::WARN,
				{RABBITMQ_WORKER} = self.name,
				{ERROR_TYPE} = e.error_type(),
				"RabbitMQ publisher {} refused a message: {e}",
				self.name,
			);

			METRICS.dropped(self.name, e.drop_reason(), 1);
		}

		result
	}

	/// The messages queued and not yet confirmed by the broker
	#[must_use]
	pub fn len(&self) -> usize { self.queue.len() }

	#[must_use]
	pub fn is_empty(&self) -> bool { self.len() == 0 }

	/// How many messages the queue holds at most
	#[must_use]
	pub fn capacity(&self) -> usize { self.queue.capacity() }
}

/// Publishes the messages of its [`RmqSender`]s, in order, in batches of up
/// to [`MAX_BATCH`] with publisher confirms
///
/// A message leaves the queue once the broker confirms it. When the channel
/// fails, the unconfirmed messages go back to the front of the queue and
/// are published on the next channel. A message the broker refuses waits,
/// from 1 s doubling up to 32 s, before it is published again, up to 10
/// times: later messages may overtake it meanwhile. At shutdown it publishes
/// what is left, if connected.
///
/// For custom setup, eg. declaring an exchange, wrap it in an
/// [`RmqWorker`] that sets up and then calls the publisher's `setup` and
/// `run`.
pub struct Publisher {
	name:  &'static str,
	queue: Arc<Queue>,
}

impl Publisher {
	/// A publisher that queues up to `capacity` messages, including those
	/// waiting for a confirm, and its sender
	#[must_use]
	pub fn new(name: &'static str, capacity: usize) -> (Self, RmqSender) {
		let queue = Arc::new(Queue::new(capacity));

		register_queue(name, &queue);

		let publisher = Self { name, queue: queue.clone() };

		(publisher, RmqSender { name, queue })
	}
}

impl RmqWorker for Publisher {
	fn name(&self) -> &'static str { self.name }

	async fn setup(&mut self, channel: &Channel) -> Result<(), RabbitMQError> {
		channel.confirm_select(ConfirmSelectOptions::default()).await?;

		Ok(())
	}

	async fn run(
		&mut self,
		channel: &Channel,
		shutdown_rx: &mut ShutdownSignalReceiver,
	) -> Result<(), RabbitMQError> {
		let mut is_closing = false;

		loop {
			let batch = tokio::select! {
				biased;
				() = shutdown_rx.wait(), if !is_closing => {
					// Publish what is left, then stop
					self.queue.close();
					is_closing = true;
					continue;
				},
				batch = self.queue.take_batch(MAX_BATCH) => batch,
			};

			let Some(batch) = batch else {
				return Ok(());
			};

			publish_batch(self.name, &self.queue, channel, batch).await?;
		}
	}
}

impl Drop for Publisher {
	fn drop(&mut self) {
		let messages_left = self.queue.close_and_drain();

		if messages_left == 0 {
			return;
		}

		event!(
			name: "rabbitmq.message_dropped",
			target: TARGET,
			Level::ERROR,
			{RABBITMQ_WORKER} = self.name,
			"RabbitMQ publisher {} stopped with {messages_left} unpublished messages",
			self.name,
		);

		METRICS.dropped(self.name, "shutdown", messages_left as u64);
	}
}

/// What became of a message published with [`publish_confirmed`]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessageDeliveryResult {
	/// The broker has it
	Confirmed,
	/// The broker refused it (nacked, or returned it as unroutable), or it
	/// could not be sent at all, with the `error.type`
	Refused(&'static str),
	/// It may not have reached the broker, as the channel failed
	Unsent,
}

/// A message the broker has, waiting for its confirm
struct PendingMessage {
	index:   usize,
	started: Instant,
	confirm: PublisherConfirm,
}

/// Publish messages in order, each in a publish span in the trace of its
/// parent, then wait for the broker to confirm them
///
/// The channel must have publisher confirms enabled. Messages go out as
/// they are: see [`OutgoingMessage::with_defaults`].
///
/// # Returns
/// What became of each message, in order, with its publish span, which ends
/// once dropped. And the error the channel failed with, if it did: the
/// messages from there on are [unsent](MessageDeliveryResult::Unsent).
pub async fn publish_confirmed(
	channel: &Channel,
	batch: &[(&OutgoingMessage, &SpanContext)],
) -> (Vec<(MessageDeliveryResult, Span)>, Option<lapin::Error>) {
	let mut failure = None;
	let mut outcomes = Vec::with_capacity(batch.len());
	let mut pending = Vec::with_capacity(batch.len());

	for &(message, parent) in batch {
		// Not tried once the channel failed
		if failure.is_some() {
			outcomes.push((MessageDeliveryResult::Unsent, Span::none()));
			continue;
		}

		let span = publish_span(message, parent);
		let index = outcomes.len();

		if let Err(e) = message.validate() {
			record_failure(&span, e.error_type(), &e.to_string());
			outcomes
				.push((MessageDeliveryResult::Refused(e.error_type()), span));
			continue;
		}

		let properties = message.publish_properties(&span.context());
		let started = Instant::now();

		let exchange = ShortString::from(message.exchange.as_str());
		let routing_key = ShortString::from(message.routing_key.as_str());
		let options = BasicPublishOptions {
			mandatory: message.mandatory,
			..BasicPublishOptions::default()
		};

		match channel
			.basic_publish(
				exchange,
				routing_key,
				options,
				&message.payload,
				properties,
			)
			.await
		{
			Ok(confirm) => {
				pending.push((
					message,
					PendingMessage { index, started, confirm },
				));
				// Settled once confirmed
				outcomes.push((MessageDeliveryResult::Unsent, span));
			},
			Err(e) => {
				let error_type = lapin_error_type(&e);
				record_failure(&span, error_type, &e.to_string());
				METRICS.sent(
					message.destination(),
					Some(error_type),
					started.elapsed(),
				);

				outcomes.push((MessageDeliveryResult::Unsent, span));
				failure = Some(e);
			},
		}
	}

	for (message, PendingMessage { index, started, confirm }) in pending {
		let destination = message.destination();
		let (delivery, span) = &mut outcomes[index];

		let refusal = match confirm.await {
			Ok(Confirmation::Ack(None) | Confirmation::NotRequested) => {
				METRICS.sent(destination, None, started.elapsed());
				*delivery = MessageDeliveryResult::Confirmed;
				continue;
			},
			Ok(Confirmation::Ack(Some(_))) => "rabbitmq_unroutable",
			Ok(Confirmation::Nack(_)) => "rabbitmq_nacked",
			Err(e) => {
				let error_type = lapin_error_type(&e);
				record_failure(span, error_type, &e.to_string());
				METRICS.sent(destination, Some(error_type), started.elapsed());

				failure.get_or_insert(e);
				continue;
			},
		};

		record_failure(span, refusal, "the broker refused the message");
		METRICS.sent(destination, Some(refusal), started.elapsed());

		*delivery = MessageDeliveryResult::Refused(refusal);
	}

	(outcomes, failure)
}

/// Publish a batch, wait for the broker to confirm it, and settle it in the
/// queue
///
/// Errors if the channel failed: the unconfirmed messages are back in the
/// queue.
async fn publish_batch(
	name: &'static str,
	queue: &Queue,
	channel: &Channel,
	batch: Vec<RMQMessageEnvelope>,
) -> Result<(), RabbitMQError> {
	let messages: Vec<(&OutgoingMessage, &SpanContext)> = batch
		.iter()
		.map(|envelope| (&envelope.message, &envelope.parent))
		.collect();
	let (outcomes, failure) = publish_confirmed(channel, &messages).await;
	drop(messages);

	let mut done = 0;
	let mut retry = Vec::with_capacity(batch.len());

	for (mut envelope, (delivery, span)) in batch.into_iter().zip(outcomes) {
		let refusal = match delivery {
			MessageDeliveryResult::Confirmed => {
				done += 1;
				continue;
			},
			MessageDeliveryResult::Unsent => {
				retry.push(envelope);
				continue;
			},
			MessageDeliveryResult::Refused(refusal) => refusal,
		};

		envelope.refusals += 1;

		if envelope.refusals < MAX_REFUSALS {
			// Give the broker time, eg. for its queue to be declared
			let delay = Backoff::after(envelope.refusals);
			envelope.retry_at = Some(Instant::now() + delay);

			retry.push(envelope);
			continue;
		}

		let destination = envelope.message.destination();

		span.in_scope(|| {
			event!(
				name: "rabbitmq.message_dropped",
				target: TARGET,
				Level::ERROR,
				{RABBITMQ_WORKER} = name,
				{MESSAGING_DESTINATION_NAME} = destination,
				{ERROR_TYPE} = refusal,
				"RabbitMQ publisher {name} dropped a message to {destination}: \
				 the broker refused it {MAX_REFUSALS} times",
			);
		});

		METRICS.dropped(name, "refused", 1);
		done += 1;
	}

	queue.settle(done, retry);

	match failure {
		Some(e) => Err(e.into()),
		None => Ok(()),
	}
}

/// The span of a message's publish, from publishing it to its confirm: in
/// the trace of `parent`, the span that queued it
fn publish_span(message: &OutgoingMessage, parent: &SpanContext) -> Span {
	let destination = message.destination();

	let span = info_span!(
		target: TARGET,
		parent: None,
		"rabbitmq.publish",
		otel.name = format!("publish {destination}"),
		otel.kind = "producer",
		{MESSAGING_SYSTEM} = SYSTEM,
		{MESSAGING_OPERATION_TYPE} = "send",
		{MESSAGING_OPERATION_NAME} = "publish",
		{MESSAGING_DESTINATION_NAME} = destination,
		{MESSAGING_RABBITMQ_DESTINATION_ROUTING_KEY} = message.routing_key(),
		{MESSAGING_MESSAGE_ID} = message.message_id(),
		{MESSAGING_MESSAGE_BODY_SIZE} = message.payload.len(),
		{SERVER_ADDRESS} = Empty,
		{SERVER_PORT} = Empty,
	);

	if let Some(broker) = BrokerTarget::get() {
		span.record(SERVER_ADDRESS, broker.host.as_str());
		span.record(SERVER_PORT, broker.port);
	}

	if parent.is_valid() {
		let parent = Context::new().with_remote_span_context(parent.clone());
		let _ = span.set_parent(parent);
	}

	if !message.cc.is_empty() {
		let keys: Vec<StringValue> = message
			.cc
			.iter()
			.take(MAX_RECORDED_CC)
			.map(|key| StringValue::from(key.clone()))
			.collect();

		span.set_attribute(
			RABBITMQ_CC_ROUTING_KEYS,
			Value::Array(Array::String(keys)),
		);
	}

	for attribute in &message.span_attributes {
		span.set_attribute(attribute.key.clone(), attribute.value.clone());
	}

	span
}

/// Mark a span as failed
fn record_failure(span: &Span, error_type: &'static str, description: &str) {
	span.set_attribute(ERROR_TYPE, error_type);
	span.set_status(Status::error(description.to_owned()));
}

#[cfg(test)]
mod tests {
	use lapin::types::{AMQPValue, FieldTable, LongString};
	use opentelemetry::trace::{
		SpanContext,
		SpanId,
		TraceFlags,
		TraceId,
		TraceState,
	};
	use opentelemetry_sdk::propagation::TraceContextPropagator;

	use super::*;

	fn headers_of(properties: &BasicProperties) -> &FieldTable {
		properties.headers().as_ref().unwrap()
	}

	#[test]
	fn json_messages_default_to_the_default_exchange() {
		let message =
			OutgoingMessage::json("notifications.cancel", &[1, 2]).unwrap();

		assert_eq!(message.exchange(), "");
		assert_eq!(message.destination(), "notifications.cancel");
		assert_eq!(message.payload(), b"[1,2]");
		assert!(message.is_mandatory());
		assert_eq!(
			message
				.properties()
				.content_type()
				.as_ref()
				.map(ShortString::as_str),
			Some("application/json")
		);
	}

	#[test]
	fn defaults_fill_in_what_is_missing() {
		let message = OutgoingMessage::new("queue", vec![]).with_defaults();

		assert_eq!(*message.properties().delivery_mode(), Some(PERSISTENT));
		assert!(message.properties().timestamp().is_some());
		let id = message.message_id().unwrap();
		assert_eq!(Uuid::parse_str(id).unwrap().get_version_num(), 7);

		// Its own are kept
		let message = OutgoingMessage::new("queue", vec![])
			.with_properties(|properties| {
				properties
					.with_message_id(ShortString::from("mine"))
					.with_delivery_mode(1)
			})
			.with_defaults();

		assert_eq!(message.message_id(), Some("mine"));
		assert_eq!(*message.properties().delivery_mode(), Some(1));
	}

	#[test]
	fn names_must_be_short_strings() {
		let long = "a".repeat(256);

		assert_eq!(
			OutgoingMessage::new(long.clone(), vec![]).validate(),
			Err(PublishError::Invalid("routing key"))
		);
		assert_eq!(
			OutgoingMessage::new("key", vec![])
				.with_exchange("ex\0change")
				.validate(),
			Err(PublishError::Invalid("exchange"))
		);
		assert_eq!(
			OutgoingMessage::new("key", vec![]).with_cc([long]).validate(),
			Err(PublishError::Invalid("CC routing key"))
		);
		assert_eq!(
			OutgoingMessage::new("key", vec![])
				.with_exchange("events")
				.with_cc(["a", "b"])
				.validate(),
			Ok(())
		);
	}

	#[test]
	fn publish_headers_keep_their_own_and_add_cc_and_the_trace() {
		opentelemetry::global::set_text_map_propagator(
			TraceContextPropagator::new(),
		);

		let cx = Context::new().with_remote_span_context(SpanContext::new(
			TraceId::from_hex("4bf92f3577b34da6a3ce929d0e0e4736").unwrap(),
			SpanId::from_hex("00f067aa0ba902b7").unwrap(),
			TraceFlags::SAMPLED,
			false,
			TraceState::default(),
		));

		let mut own = FieldTable::default();
		own.insert(
			ShortString::from("x-custom"),
			AMQPValue::LongString(LongString::from("kept")),
		);

		let message = OutgoingMessage::new("reservation.created", vec![])
			.with_exchange("events")
			.with_cc(["location.1", "profile.2"])
			.with_properties(|properties| properties.with_headers(own));

		let properties = message.publish_properties(&cx);
		let headers = headers_of(&properties).inner();

		assert!(headers.contains_key("x-custom"));
		assert!(headers.contains_key("traceparent"));
		assert_eq!(
			headers.get(CC_HEADER),
			Some(&build_cc_header(&[
				String::from("location.1"),
				String::from("profile.2")
			]))
		);
	}

	#[test]
	fn no_cc_header_without_extra_keys() {
		let message = OutgoingMessage::new("queue", vec![]);
		let properties = message.publish_properties(&Context::new());

		assert!(!headers_of(&properties).contains_key(CC_HEADER));
	}

	#[tokio::test]
	async fn senders_refuse_what_cannot_be_published() {
		let (publisher, sender) = Publisher::new("test", 1);

		assert_eq!(
			sender.publish(OutgoingMessage::new("a".repeat(300), vec![])),
			Err(PublishError::Invalid("routing key"))
		);

		sender.publish(OutgoingMessage::new("queue", vec![])).unwrap();
		assert_eq!(sender.len(), 1);
		assert_eq!(
			sender.publish(OutgoingMessage::new("queue", vec![])),
			Err(PublishError::QueueFull)
		);

		// Its queue goes with it
		drop(publisher);
		assert!(sender.is_empty());
		assert_eq!(
			sender.publish(OutgoingMessage::new("queue", vec![])),
			Err(PublishError::ShutDown)
		);
	}
}
