//! The publisher against a real database and broker: only run by
//! `make test-broker`

mod common;

use std::time::Duration;

use events::Event;
use events::publisher::{
	CONTENT_TYPE,
	EventPublisher,
	RepublishError,
	republish,
};
use jiff::Timestamp;
use lapin::options::{
	BasicGetOptions,
	ExchangeDeclareOptions,
	ExchangeDeleteOptions,
	QueueBindOptions,
	QueueDeclareOptions,
	QueueDeleteOptions,
};
use lapin::types::{AMQPValue, FieldTable, ShortString};
use lapin::{Channel, Connection, ConnectionProperties, ExchangeKind};
use opentelemetry::global;
use opentelemetry::trace::{SpanKind, TracerProvider};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use opentelemetry_semantic_conventions::attribute::{
	CLOUDEVENTS_EVENT_ID,
	CLOUDEVENTS_EVENT_TYPE,
};
use rabbitmq_worker::{RabbitMQError, RabbitMQWorkerManager, RmqWorker};
use tokio::time::Instant;
use tracing_subscriber::layer::SubscriberExt;
use uuid::Uuid;

use crate::common::{EVENT_TYPE, World, in_2000, now};

/// How long anything may take to arrive
const TIMEOUT: Duration = Duration::from_secs(30);

const TRACEPARENT: &str =
	"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

fn url() -> String {
	std::env::var("RABBITMQ_URL").expect("RABBITMQ_URL is not set")
}

/// A name no other test uses
fn unique(prefix: &str) -> String { format!("{prefix}-{}", Uuid::now_v7()) }

/// A connection of the test's own, to declare and inspect with
async fn test_connection() -> Connection {
	Connection::connect(&url(), ConnectionProperties::default()).await.unwrap()
}

/// Declare a topic exchange, as the events service does
async fn declare_exchange(channel: &Channel, name: &str) {
	channel
		.exchange_declare(
			ShortString::from(name),
			ExchangeKind::Topic,
			ExchangeDeclareOptions {
				durable: true,
				..ExchangeDeclareOptions::default()
			},
			FieldTable::default(),
		)
		.await
		.unwrap();
}

/// Wait for a condition, up to [`TIMEOUT`]
async fn eventually(what: &str, mut condition: impl AsyncFnMut() -> bool) {
	let deadline = Instant::now() + TIMEOUT;

	while !condition().await {
		assert!(Instant::now() < deadline, "timed out waiting until {what}");
		tokio::time::sleep(Duration::from_millis(100)).await;
	}
}

#[tokio::test]
#[ignore = "needs a RabbitMQ broker"]
async fn the_publisher_is_not_set_up_without_its_exchange() {
	let world = World::new();
	let connection = test_connection().await;
	let exchange = unique("test-missing");

	let mut publisher =
		EventPublisher::new(world.db.clone(), exchange.clone(), "test");

	let channel = connection.create_channel().await.unwrap();
	let error = publisher.setup(&channel).await.unwrap_err();
	assert!(
		matches!(&error, RabbitMQError::Lapin(e) if e.is_amqp_soft_error()),
		"a missing exchange is a setup error: {error}",
	);

	// Once the events service declared it. The failure closed the channel.
	let channel = connection.create_channel().await.unwrap();
	declare_exchange(&channel, &exchange).await;
	publisher.setup(&channel).await.unwrap();

	channel
		.exchange_delete(
			ShortString::from(exchange.as_str()),
			ExchangeDeleteOptions::default(),
		)
		.await
		.unwrap();
}

#[tokio::test]
#[ignore = "needs a RabbitMQ broker"]
#[allow(clippy::too_many_lines)]
async fn committed_events_are_published_as_cloudevents() {
	global::set_text_map_propagator(TraceContextPropagator::new());

	let exporter = InMemorySpanExporter::default();
	let provider = SdkTracerProvider::builder()
		.with_simple_exporter(exporter.clone())
		.build();
	let subscriber = tracing_subscriber::registry().with(
		tracing_opentelemetry::layer().with_tracer(provider.tracer("test")),
	);
	let _subscriber = tracing::subscriber::set_default(subscriber);

	let world = World::new();
	let connection = test_connection().await;
	let channel = connection.create_channel().await.unwrap();

	// The events service's exchange, and a queue for this test's events
	let exchange = unique("test-events");
	let queue = unique("test-events");
	declare_exchange(&channel, &exchange).await;
	channel
		.queue_declare(
			ShortString::from(queue.as_str()),
			QueueDeclareOptions {
				durable: true,
				..QueueDeclareOptions::default()
			},
			FieldTable::default(),
		)
		.await
		.unwrap();
	channel
		.queue_bind(
			ShortString::from(queue.as_str()),
			ShortString::from(exchange.as_str()),
			ShortString::from(EVENT_TYPE),
			QueueBindOptions::default(),
			FieldTable::default(),
		)
		.await
		.unwrap();

	let rabbitmq = RabbitMQWorkerManager::start(&url(), &unique("test"));
	rabbitmq.spawn(EventPublisher::new(
		world.db.clone(),
		exchange.clone(),
		"test",
	));

	// Emitted as every change does, in the trace of its request
	let event = Event {
		traceparent: Some(String::from(TRACEPARENT)),
		..World::event(Timestamp::now())
	};
	let id = event.id;
	world.run(move |ctx| event.emit(ctx).unwrap()).await;

	// Skipping other events of its type the database may have
	let mut message = None;
	eventually("the event arrives", async || {
		message = channel
			.basic_get(
				ShortString::from(queue.as_str()),
				BasicGetOptions { no_ack: true },
			)
			.await
			.unwrap()
			.filter(|message| {
				message
					.delivery
					.properties
					.message_id()
					.as_ref()
					.map(ShortString::as_str)
					== Some(id.to_string().as_str())
			});
		message.is_some()
	})
	.await;

	let message = message.unwrap();
	let properties = &message.delivery.properties;

	assert_eq!(message.delivery.routing_key.as_str(), EVENT_TYPE);
	assert_eq!(
		properties.message_id().as_ref().map(ShortString::as_str),
		Some(id.to_string().as_str())
	);
	assert_eq!(
		properties.content_type().as_ref().map(ShortString::as_str),
		Some(CONTENT_TYPE)
	);
	assert_eq!(*properties.delivery_mode(), Some(2));

	// The publish continues the trace of the request
	let Some(AMQPValue::LongString(header)) = properties
		.headers()
		.as_ref()
		.and_then(|headers| headers.inner().get("traceparent").cloned())
	else {
		panic!("no traceparent header: {properties:?}");
	};
	assert!(
		header.to_string().starts_with("00-4bf92f3577b34da6a3ce929d0e0e4736-"),
		"{header}",
	);

	let body: serde_json::Value =
		serde_json::from_slice(&message.delivery.data).unwrap();
	assert_eq!(body["specversion"], "1.0");
	assert_eq!(body["id"], id.to_string());
	assert_eq!(body["type"], EVENT_TYPE);
	assert_eq!(body["source"], "test");
	assert_eq!(body["producer"], "test");
	assert_eq!(body["actortype"], "system");
	assert_eq!(body["actorid"], "database_tests");
	// The request's, not the publish's
	assert_eq!(body["traceparent"], TRACEPARENT);
	assert_eq!(body["data"], serde_json::json!({ "test": true }));

	// Marked published once confirmed
	eventually("the event is marked published", async || {
		world.row(id).await.unwrap().published_at.is_some()
	})
	.await;

	let publish_name = format!("publish {exchange}");
	let spans = exporter.get_finished_spans().unwrap();
	let publish = spans
		.iter()
		.find(|span| {
			span.name == publish_name
				&& span.attributes.iter().any(|kv| {
					kv.key.as_str() == CLOUDEVENTS_EVENT_ID
						&& kv.value.as_str() == id.to_string()
				})
		})
		.unwrap();

	assert_eq!(publish.span_kind, SpanKind::Producer);
	assert_eq!(
		publish.span_context.trace_id().to_string(),
		"4bf92f3577b34da6a3ce929d0e0e4736"
	);
	assert_eq!(publish.parent_span_id.to_string(), "00f067aa0ba902b7");
	assert!(publish.attributes.iter().any(|kv| {
		kv.key.as_str() == CLOUDEVENTS_EVENT_TYPE
			&& kv.value.as_str() == EVENT_TYPE
	}));

	rabbitmq.shutdown();
	assert!(rabbitmq.wait_closed(Duration::from_secs(5)).await);

	channel
		.queue_delete(
			ShortString::from(queue.as_str()),
			QueueDeleteOptions::default(),
		)
		.await
		.unwrap();
	channel
		.exchange_delete(
			ShortString::from(exchange.as_str()),
			ExchangeDeleteOptions::default(),
		)
		.await
		.unwrap();
}

/// Whether they were published before or not, and only in the given period
#[tokio::test]
#[ignore = "needs a RabbitMQ broker"]
async fn a_period_is_published_again_to_one_queue() {
	let world = World::new();
	let events = world.insert(4).await;
	world.set_published_at(events[1], now()).await;

	let connection = test_connection().await;
	let channel = connection.create_channel().await.unwrap();
	let queue = unique("test-events");

	let republish = async || {
		let (from, until) = (in_2000(1), in_2000(3));
		let db = world.db.clone();

		republish(&url(), db, "test", &queue, from, until).await
	};

	let error = republish().await.unwrap_err();
	assert!(
		matches!(error, RepublishError::RabbitMQ(_)),
		"there is no such queue yet: {error}",
	);

	channel
		.queue_declare(
			ShortString::from(queue.as_str()),
			QueueDeclareOptions {
				durable: true,
				..QueueDeclareOptions::default()
			},
			FieldTable::default(),
		)
		.await
		.unwrap();
	assert_eq!(republish().await.unwrap(), 2);

	let mut received = vec![];
	while let Some(message) = channel
		.basic_get(
			ShortString::from(queue.as_str()),
			BasicGetOptions { no_ack: true },
		)
		.await
		.unwrap()
	{
		let body: serde_json::Value =
			serde_json::from_slice(&message.delivery.data).unwrap();
		assert_eq!(body["producer"], "test");
		assert_eq!(body["type"], EVENT_TYPE);

		received.push(body["id"].as_str().unwrap().to_owned());
	}
	assert_eq!(received, [events[1], events[2]].map(|id| id.to_string()));

	// It leaves the outbox alone
	assert!(world.row(events[1]).await.unwrap().published_at.is_some());
	assert!(world.row(events[2]).await.unwrap().published_at.is_none());

	channel
		.queue_delete(
			ShortString::from(queue.as_str()),
			QueueDeleteOptions::default(),
		)
		.await
		.unwrap();
}
