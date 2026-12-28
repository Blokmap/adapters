//! Tests against a real broker, with the management plugin, eg.
//!
//! ```sh
//! docker run -d --rm --name rmq-test -p 5673:5672 -p 15673:15672 \
//!     rabbitmq:4-management-alpine
//! RABBITMQ_URL=amqp://guest:guest@localhost:5673/%2f \
//! RABBITMQ_MANAGEMENT_URL=http://localhost:15673 \
//!     cargo test -p rabbitmq-worker --test broker_tests -- --ignored --test-threads=1
//! ```

use std::collections::HashSet;
use std::convert::Infallible;
use std::time::Duration;

use lapin::message::Delivery;
use lapin::options::{
	BasicGetOptions,
	BasicPublishOptions,
	ExchangeDeclareOptions,
	QueueBindOptions,
	QueueDeclareOptions,
};
use lapin::types::{AMQPValue, FieldTable, ShortString};
use lapin::{
	BasicProperties,
	Channel,
	Connection,
	ConnectionProperties,
	ExchangeKind,
};
use opentelemetry::global;
use opentelemetry::trace::{SpanKind, TracerProvider};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use rabbitmq_worker::{
	Consumer,
	DeliveryHandler,
	OutgoingMessage,
	Publisher,
	RabbitMQError,
	RabbitMQWorkerManager,
};
use tokio::sync::mpsc;
use tokio::time::Instant;
use tracing::info_span;
use tracing_subscriber::layer::SubscriberExt;
use url::Url;
use uuid::Uuid;

/// How long anything may take to arrive
const TIMEOUT: Duration = Duration::from_secs(30);

fn url() -> String {
	std::env::var("RABBITMQ_URL").expect("RABBITMQ_URL is not set")
}

fn management_url() -> String {
	std::env::var("RABBITMQ_MANAGEMENT_URL")
		.expect("RABBITMQ_MANAGEMENT_URL is not set")
}

/// A name no other test uses
fn unique(prefix: &str) -> String { format!("{prefix}-{}", Uuid::now_v7()) }

/// A channel of the test's own, to declare and inspect with
async fn test_channel() -> (Connection, Channel) {
	let connection =
		Connection::connect(&url(), ConnectionProperties::default())
			.await
			.unwrap();
	let channel = connection.create_channel().await.unwrap();

	(connection, channel)
}

/// Declare a queue that the broker deletes a minute after it is last used.
/// Durable: RabbitMQ 4 no longer allows transient queues that aren't
/// exclusive.
async fn declare_queue(channel: &Channel, name: &str) {
	let mut arguments = FieldTable::default();
	arguments
		.insert(ShortString::from("x-expires"), AMQPValue::LongInt(60_000));

	channel
		.queue_declare(
			ShortString::from(name),
			QueueDeclareOptions {
				durable: true,
				..QueueDeclareOptions::default()
			},
			arguments,
		)
		.await
		.unwrap();
}

/// Take up to `count` messages off a queue, waiting for them up to
/// [`TIMEOUT`]
async fn take(channel: &Channel, queue: &str, count: usize) -> Vec<Vec<u8>> {
	let deadline = Instant::now() + TIMEOUT;
	let mut messages = vec![];

	while messages.len() < count && Instant::now() < deadline {
		let message = channel
			.basic_get(
				ShortString::from(queue),
				BasicGetOptions { no_ack: true },
			)
			.await
			.unwrap();

		match message {
			Some(message) => messages.push(message.delivery.data),
			None => tokio::time::sleep(Duration::from_millis(50)).await,
		}
	}

	messages
}

/// Wait for a condition, up to [`TIMEOUT`]
async fn eventually(what: &str, mut condition: impl AsyncFnMut() -> bool) {
	let deadline = Instant::now() + TIMEOUT;

	while !condition().await {
		assert!(Instant::now() < deadline, "timed out waiting until {what}");
		tokio::time::sleep(Duration::from_millis(100)).await;
	}
}

/// The connections the broker has with this name, from the management API
async fn connections_named(name: &str) -> Vec<String> {
	let url = Url::parse(&url()).unwrap();
	let connections: Vec<serde_json::Value> = reqwest::Client::new()
		.get(format!("{}/api/connections", management_url()))
		.basic_auth(url.username(), url.password())
		.send()
		.await
		.unwrap()
		.json()
		.await
		.unwrap();

	connections
		.iter()
		.filter(|connection| {
			connection["client_properties"]["connection_name"] == name
		})
		.filter_map(|connection| connection["name"].as_str())
		.map(str::to_owned)
		.collect()
}

/// Make the broker close the connections with this name, as a broker
/// restart or a network failure would
async fn kill_connections(name: &str) {
	let amqp_url = Url::parse(&url()).unwrap();
	let mut connections = vec![];

	// The management API lists new connections with a delay
	eventually("the connection is listed", async || {
		connections = connections_named(name).await;
		!connections.is_empty()
	})
	.await;

	for connection in connections {
		let mut url =
			Url::parse(&format!("{}/api/connections/", management_url()))
				.unwrap();
		url.path_segments_mut().unwrap().pop_if_empty().push(&connection);

		let response = reqwest::Client::new()
			.delete(url)
			.basic_auth(amqp_url.username(), amqp_url.password())
			.send()
			.await
			.unwrap();

		assert!(response.status().is_success(), "{}", response.status());
	}
}

/// Collects the payloads of the deliveries of a queue
struct Collect {
	queue:   String,
	/// Only check the queue exists, don't declare it
	passive: bool,
	sender:  mpsc::UnboundedSender<Vec<u8>>,
}

impl DeliveryHandler for Collect {
	type Error = Infallible;

	async fn declare(
		&self,
		channel: &Channel,
	) -> Result<ShortString, RabbitMQError> {
		if self.passive {
			channel
				.queue_declare(
					ShortString::from(self.queue.as_str()),
					QueueDeclareOptions {
						passive: true,
						..QueueDeclareOptions::default()
					},
					FieldTable::default(),
				)
				.await?;
		} else {
			declare_queue(channel, &self.queue).await;
		}

		Ok(ShortString::from(self.queue.as_str()))
	}

	#[allow(clippy::unused_async_trait_impl)]
	async fn handle(&self, delivery: &Delivery) -> Result<(), Infallible> {
		let _ = self.sender.send(delivery.data.clone());

		Ok(())
	}
}

#[tokio::test]
#[ignore = "needs a RabbitMQ broker"]
async fn consumers_continue_the_trace_of_the_publisher() {
	global::set_text_map_propagator(TraceContextPropagator::new());

	let exporter = InMemorySpanExporter::default();
	let provider = SdkTracerProvider::builder()
		.with_simple_exporter(exporter.clone())
		.build();
	let subscriber = tracing_subscriber::registry().with(
		tracing_opentelemetry::layer().with_tracer(provider.tracer("test")),
	);
	let _subscriber = tracing::subscriber::set_default(subscriber);

	let queue = unique("test-trace");
	let rabbitmq = RabbitMQWorkerManager::start(&url(), &unique("test"));

	let (sender, mut received) = mpsc::unbounded_channel();
	rabbitmq.spawn(Consumer::new(
		"collect",
		Collect { queue: queue.clone(), passive: false, sender },
	));

	let (publisher, outgoing) = Publisher::new("test", 10);
	rabbitmq.spawn(publisher);

	// Declared by the consumer
	rabbitmq.wait_connected().await;
	let (_connection, channel) = test_channel().await;
	declare_queue(&channel, &queue).await;

	let request = info_span!("request");
	request
		.in_scope(|| {
			outgoing
				.publish(OutgoingMessage::new(queue.as_str(), b"hi".to_vec()))
		})
		.unwrap();
	drop(request);

	let payload = tokio::time::timeout(TIMEOUT, received.recv()).await;
	assert_eq!(payload.unwrap().unwrap(), b"hi");

	let publish_name = format!("publish {queue}");
	let process_name = format!("process {queue}");

	let mut spans = vec![];
	eventually("both spans ended", async || {
		spans = exporter.get_finished_spans().unwrap();
		spans.iter().any(|span| span.name == process_name)
	})
	.await;

	let request = spans.iter().find(|span| span.name == "request").unwrap();
	let publish = spans.iter().find(|span| span.name == publish_name).unwrap();
	let process = spans.iter().find(|span| span.name == process_name).unwrap();

	assert_eq!(publish.span_kind, SpanKind::Producer);
	assert_eq!(process.span_kind, SpanKind::Consumer);

	let trace_id = request.span_context.trace_id();
	assert_eq!(publish.span_context.trace_id(), trace_id);
	assert_eq!(process.span_context.trace_id(), trace_id);
	assert_eq!(publish.parent_span_id, request.span_context.span_id());
	assert_eq!(process.parent_span_id, publish.span_context.span_id());

	rabbitmq.shutdown();
	assert!(rabbitmq.wait_closed(Duration::from_secs(5)).await);
}

#[tokio::test]
#[ignore = "needs a RabbitMQ broker"]
async fn cc_routes_with_every_key() {
	let (_connection, channel) = test_channel().await;

	let exchange = unique("test-cc");
	channel
		.exchange_declare(
			ShortString::from(exchange.as_str()),
			ExchangeKind::Direct,
			ExchangeDeclareOptions {
				auto_delete: true,
				..ExchangeDeclareOptions::default()
			},
			FieldTable::default(),
		)
		.await
		.unwrap();

	let queues: Vec<String> =
		["type", "location", "other"].iter().map(|key| unique(key)).collect();

	for (queue, key) in queues.iter().zip(["type", "location.1", "other"]) {
		declare_queue(&channel, queue).await;
		channel
			.queue_bind(
				ShortString::from(queue.as_str()),
				ShortString::from(exchange.as_str()),
				ShortString::from(key),
				QueueBindOptions::default(),
				FieldTable::default(),
			)
			.await
			.unwrap();
	}

	let rabbitmq = RabbitMQWorkerManager::start(&url(), &unique("test"));
	let (publisher, sender) = Publisher::new("test", 10);
	rabbitmq.spawn(publisher);

	sender
		.publish(
			OutgoingMessage::new("type", b"event".to_vec())
				.with_exchange(exchange.as_str())
				.with_cc(["location.1", "profile.2"])
				.with_mandatory(false),
		)
		.unwrap();

	assert_eq!(take(&channel, &queues[0], 1).await, [b"event"]);
	assert_eq!(take(&channel, &queues[1], 1).await, [b"event"]);

	// Confirmed, so the broker routed it everywhere it goes
	eventually("the event is confirmed", async || sender.is_empty()).await;
	let other = channel
		.basic_get(
			ShortString::from(queues[2].as_str()),
			BasicGetOptions { no_ack: true },
		)
		.await
		.unwrap();
	assert!(other.is_none());

	rabbitmq.shutdown();
	rabbitmq.wait_closed(Duration::from_secs(5)).await;
}

#[tokio::test]
#[ignore = "needs a RabbitMQ broker"]
async fn unroutable_messages_wait_only_if_mandatory() {
	let rabbitmq = RabbitMQWorkerManager::start(&url(), &unique("test"));
	let (publisher, sender) = Publisher::new("test", 10);
	rabbitmq.spawn(publisher);

	// Nobody listens for it: that is fine for an event
	sender
		.publish(
			OutgoingMessage::new(unique("nobody"), b"event".to_vec())
				.with_exchange("amq.direct")
				.with_mandatory(false),
		)
		.unwrap();

	eventually("the event is confirmed", async || sender.is_empty()).await;

	// A mandatory message is kept until its queue exists
	let queue = unique("test-late");
	sender
		.publish(OutgoingMessage::new(queue.as_str(), b"late".to_vec()))
		.unwrap();

	tokio::time::sleep(Duration::from_millis(500)).await;
	assert_eq!(sender.len(), 1);

	let (_connection, channel) = test_channel().await;
	declare_queue(&channel, &queue).await;

	assert_eq!(take(&channel, &queue, 1).await, [b"late"]);

	rabbitmq.shutdown();
	rabbitmq.wait_closed(Duration::from_secs(5)).await;
}

#[tokio::test]
#[ignore = "needs a RabbitMQ broker"]
async fn messages_survive_a_lost_connection_in_order() {
	let name = unique("test");
	let queue = unique("test-reconnect");

	let (_connection, channel) = test_channel().await;
	declare_queue(&channel, &queue).await;

	let rabbitmq = RabbitMQWorkerManager::start(&url(), &name);
	let (publisher, sender) = Publisher::new("test", 100);
	rabbitmq.spawn(publisher);

	let publish = |n: u8| {
		sender.publish(OutgoingMessage::new(queue.as_str(), vec![n])).unwrap();
	};

	for n in 1..=5 {
		publish(n);
	}
	eventually("the first messages are confirmed", async || sender.is_empty())
		.await;

	kill_connections(&name).await;

	// Queued while there is no connection
	for n in 6..=10 {
		publish(n);
	}

	eventually("the reconnect", async || rabbitmq.is_connected()).await;
	eventually("every message is confirmed", async || sender.is_empty()).await;

	let mut seen = HashSet::new();
	let received: Vec<u8> = take(&channel, &queue, 20)
		.await
		.into_iter()
		.map(|payload| payload[0])
		// At least once: a message whose confirm was lost is sent again
		.filter(|n| seen.insert(*n))
		.collect();

	assert_eq!(received, (1..=10).collect::<Vec<u8>>());

	rabbitmq.shutdown();
	rabbitmq.wait_closed(Duration::from_secs(5)).await;
}

#[tokio::test]
#[ignore = "needs a RabbitMQ broker"]
async fn a_channel_error_keeps_the_connection() {
	let name = unique("test");
	let queue = unique("test-channel-error");

	let rabbitmq = RabbitMQWorkerManager::start(&url(), &name);

	// Fails to set up until the queue exists: the broker closes its channel
	let (sender, mut received) = mpsc::unbounded_channel();
	rabbitmq.spawn(Consumer::new(
		"collect",
		Collect { queue: queue.clone(), passive: true, sender },
	));

	rabbitmq.wait_connected().await;
	tokio::time::sleep(Duration::from_millis(500)).await;

	let (_connection, channel) = test_channel().await;
	declare_queue(&channel, &queue).await;

	channel
		.basic_publish(
			ShortString::from(""),
			ShortString::from(queue.as_str()),
			BasicPublishOptions::default(),
			b"after",
			BasicProperties::default(),
		)
		.await
		.unwrap();

	let payload = tokio::time::timeout(TIMEOUT, received.recv()).await;
	assert_eq!(payload.unwrap().unwrap(), b"after");

	assert!(rabbitmq.is_connected());
	eventually("the connection is listed", async || {
		!connections_named(&name).await.is_empty()
	})
	.await;
	assert_eq!(connections_named(&name).await.len(), 1);

	rabbitmq.shutdown();
	assert!(rabbitmq.wait_closed(Duration::from_secs(5)).await);
}

#[tokio::test]
#[ignore = "needs a RabbitMQ broker"]
async fn shutdown_flushes_the_queue() {
	let queue = unique("test-flush");

	let (_connection, channel) = test_channel().await;
	declare_queue(&channel, &queue).await;

	let rabbitmq = RabbitMQWorkerManager::start(&url(), &unique("test"));
	let (publisher, sender) = Publisher::new("test", 1_000);
	rabbitmq.spawn(publisher);
	rabbitmq.wait_connected().await;

	for n in 0..200_u32 {
		sender
			.publish(OutgoingMessage::new(queue.as_str(), n.to_be_bytes()))
			.unwrap();
	}

	rabbitmq.shutdown();
	assert!(rabbitmq.wait_closed(Duration::from_secs(5)).await);
	assert!(sender.is_empty());

	assert_eq!(take(&channel, &queue, 200).await.len(), 200);
}
