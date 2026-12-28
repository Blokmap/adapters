//! The ready-made consuming worker: a [`DeliveryHandler`] says what to
//! consume and how to handle a delivery, the [`Consumer`] does the
//! rest

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::OnceLock;

use error_type::ErrorType;
use futures::{FutureExt, StreamExt};
use lapin::message::Delivery;
use lapin::options::{
	BasicAckOptions,
	BasicConsumeOptions,
	BasicQosOptions,
	BasicRejectOptions,
};
use lapin::types::{FieldTable, ShortString};
use lapin::{Channel, Consumer as MessageConsumer};
use opentelemetry::trace::Status;
use opentelemetry_semantic_conventions::attribute::{
	ERROR_TYPE,
	MESSAGING_DESTINATION_NAME,
	MESSAGING_MESSAGE_BODY_SIZE,
	MESSAGING_MESSAGE_ID,
	MESSAGING_OPERATION_NAME,
	MESSAGING_OPERATION_TYPE,
	MESSAGING_RABBITMQ_DESTINATION_ROUTING_KEY,
	MESSAGING_RABBITMQ_MESSAGE_DELIVERY_TAG,
	MESSAGING_SYSTEM,
	SERVER_ADDRESS,
	SERVER_PORT,
};
use opentelemetry_semantic_conventions::trace::EXCEPTION_MESSAGE;
use tokio::time::Instant;
use tracing::field::Empty;
use tracing::{Instrument, Level, Span};
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::connection::BrokerTarget;
use crate::error::RabbitMQError;
use crate::metrics::{METRICS, SYSTEM};
use crate::propagation::{extract_ctx, extract_delivery_count};
use crate::worker::{RmqWorker, ShutdownSignalReceiver};
use crate::{MESSAGE_DELIVERY_COUNT, RABBITMQ_WORKER, TARGET};

/// How many deliveries a consumer handles at once by default
const DEFAULT_PREFETCH: u16 = 16;

/// What a [`Consumer`] consumes, and how it handles a delivery
pub trait DeliveryHandler: Send + Sync + 'static {
	/// Why handling a delivery failed. Its message is logged, so it must not
	/// contain what the message holds.
	type Error: std::error::Error + ErrorType + Send;

	/// Declare (or check) the queue to consume and whatever it needs, eg.
	/// its bindings, and return its name. Called on every new channel.
	fn declare(
		&self,
		channel: &Channel,
	) -> impl Future<Output = Result<ShortString, RabbitMQError>> + Send;

	/// Handle a delivery, in its process span: `Ok` acks it, `Err` rejects
	/// it
	fn handle(
		&self,
		delivery: &Delivery,
	) -> impl Future<Output = Result<(), Self::Error>> + Send;

	/// Whether a delivery that failed with `error` goes back to the queue,
	/// to be delivered again. By default it does not, so a message that
	/// always fails can't loop: dead-letter the queue to keep those.
	fn requeue(&self, error: &Self::Error) -> bool {
		let _ = error;
		false
	}
}

/// Consumes a queue with a [`DeliveryHandler`], handling up to `prefetch`
/// deliveries at once (16 by default)
///
/// Each delivery is handled in a `process {queue}` span, in the trace of its
/// publisher, then acked or rejected. A handler that panics rejects its
/// delivery. At shutdown it stops taking deliveries and lets those it has
/// finish.
pub struct Consumer<H> {
	name:     &'static str,
	handler:  H,
	prefetch: u16,
	/// The message consumer started by the last setup, and its queue
	inner:    Option<(MessageConsumer, ShortString)>,
}

impl<H: DeliveryHandler> Consumer<H> {
	#[must_use]
	pub fn new(name: &'static str, handler: H) -> Self {
		Self { name, handler, prefetch: DEFAULT_PREFETCH, inner: None }
	}

	/// Handle up to `prefetch` deliveries at once, at least 1
	#[must_use]
	pub fn prefetch(mut self, prefetch: u16) -> Self {
		self.prefetch = prefetch.max(1);
		self
	}
}

impl<H: DeliveryHandler> RmqWorker for Consumer<H> {
	fn name(&self) -> &'static str { self.name }

	async fn setup(&mut self, channel: &Channel) -> Result<(), RabbitMQError> {
		channel.basic_qos(self.prefetch, BasicQosOptions::default()).await?;

		let queue = self.handler.declare(channel).await?;

		let message_consumer = channel
			.basic_consume(
				queue.clone(),
				// Named by the broker
				ShortString::from(""),
				BasicConsumeOptions::default(),
				FieldTable::default(),
			)
			.await?;

		self.inner = Some((message_consumer, queue));

		Ok(())
	}

	async fn run(
		&mut self,
		_channel: &Channel,
		shutdown_rx: &mut ShutdownSignalReceiver,
	) -> Result<(), RabbitMQError> {
		let Some((consumer, queue)) = self.inner.take() else {
			return Err(RabbitMQError::ConsumerCancelled);
		};

		let name = self.name;
		let handler = &self.handler;
		let queue = queue.as_str();
		// The stream ends after its first error
		let failure = OnceLock::new();

		consumer
			.take_until(shutdown_rx.wait())
			.for_each_concurrent(usize::from(self.prefetch), |delivery| {
				let failure = &failure;

				async move {
					match delivery {
						Ok(delivery) => {
							handle_delivery(handler, name, queue, delivery)
								.await;
						},
						Err(e) => {
							let _ = failure.set(e);
						},
					}
				}
			})
			.await;

		if let Some(e) = failure.into_inner() {
			return Err(e.into());
		}

		if shutdown_rx.is_signalled() {
			return Ok(());
		}

		Err(RabbitMQError::ConsumerCancelled)
	}
}

/// Handle a delivery in its process span, then ack or reject it
async fn handle_delivery<H: DeliveryHandler>(
	handler: &H,
	name: &'static str,
	queue: &str,
	delivery: Delivery,
) {
	let span = process_span(queue, &delivery);
	let started = Instant::now();

	let outcome = AssertUnwindSafe(handler.handle(&delivery))
		.catch_unwind()
		.instrument(span.clone())
		.await;

	let (error_type, requeue) = match outcome {
		Ok(Ok(())) => {
			// A failed ack means the channel is gone: the broker delivers it
			// again
			let _ = delivery.acker.ack(BasicAckOptions::default()).await;

			METRICS.processed(queue, None, started.elapsed());
			return;
		},
		Ok(Err(e)) => {
			let requeue = handler.requeue(&e);
			log_failure(&span, name, e.error_type(), &e.to_string(), requeue);

			(e.error_type(), requeue)
		},
		Err(_) => {
			log_failure(&span, name, "panic", "the handler panicked", false);

			("panic", false)
		},
	};

	let _ = delivery.acker.reject(BasicRejectOptions { requeue }).await;

	METRICS.processed(queue, Some(error_type), started.elapsed());
}

/// The span of a delivery's processing, in the trace of its publisher
fn process_span(queue: &str, delivery: &Delivery) -> Span {
	let message_id =
		delivery.properties.message_id().as_ref().map(ShortString::as_str);

	let span = info_span!(
		target: TARGET,
		parent: None,
		"rabbitmq.process",
		otel.name = format!("process {queue}"),
		otel.kind = "consumer",
		{MESSAGING_SYSTEM} = SYSTEM,
		{MESSAGING_OPERATION_TYPE} = "process",
		{MESSAGING_OPERATION_NAME} = "process",
		{MESSAGING_DESTINATION_NAME} = queue,
		{MESSAGING_RABBITMQ_DESTINATION_ROUTING_KEY} =
			delivery.routing_key.as_str(),
		{MESSAGING_RABBITMQ_MESSAGE_DELIVERY_TAG} = delivery.delivery_tag,
		{MESSAGING_MESSAGE_ID} = message_id,
		{MESSAGING_MESSAGE_BODY_SIZE} = delivery.data.len(),
		{MESSAGE_DELIVERY_COUNT} = extract_delivery_count(delivery),
		{SERVER_ADDRESS} = Empty,
		{SERVER_PORT} = Empty,
	);

	if let Some(broker) = BrokerTarget::get() {
		span.record(SERVER_ADDRESS, broker.host.as_str());
		span.record(SERVER_PORT, broker.port);
	}

	let _ =
		span.set_parent(extract_ctx(delivery.properties.headers().as_ref()));

	span
}

/// Mark a process span as failed and log why
fn log_failure(
	span: &Span,
	name: &'static str,
	error_type: &'static str,
	message: &str,
	requeue: bool,
) {
	span.set_attribute(ERROR_TYPE, error_type);
	span.set_status(Status::error(message.to_owned()));

	let outcome = if requeue { "requeued" } else { "rejected" };

	span.in_scope(|| {
		event!(
			name: "rabbitmq.process_failed",
			target: TARGET,
			Level::ERROR,
			{RABBITMQ_WORKER} = name,
			{ERROR_TYPE} = error_type,
			{EXCEPTION_MESSAGE} = message,
			"RabbitMQ consumer {name} failed to process a message, {outcome}: \
			 {message}",
		);
	});
}
