//! RabbitMQ: one supervised connection, shared by workers that each work on
//! their own channel
//!
//! [`RabbitMQWorkerManager`] keeps the connection up, reconnecting with a
//! backoff, and [spawns](RabbitMQWorkerManager::spawn) workers. A worker is
//! anything that implements [`RmqWorker`]: it is set up on a fresh channel at
//! the start and after every failure or reconnect. Two are ready-made:
//!
//! - [`Publisher`]: [`RmqSender`]s queue [`OutgoingMessage`]s without blocking,
//!   in a bounded queue that keeps them while disconnected; the publisher sends
//!   them with publisher confirms.
//! - [`Consumer`]: consumes a queue with a [`DeliveryHandler`].
//!
//! A worker that needs to know when the broker has its messages, eg. to mark
//! them sent in a database, publishes them itself with [`publish_confirmed`].
//!
//! ```no_run
//! # use rabbitmq_worker::{OutgoingMessage, Publisher, RabbitMQWorkerManager};
//! # async fn example() {
//! let rabbitmq =
//!     RabbitMQWorkerManager::start("amqp://localhost:5672/%2f", "core (pod)");
//!
//! let (publisher, sender) = Publisher::new("events", 10_000);
//! rabbitmq.spawn(publisher);
//!
//! // An event for those bound to its type, its location or its profile
//! let event = OutgoingMessage::json("reservation.created", &42).unwrap();
//! let event = event.with_exchange("events").with_mandatory(false);
//! let _ = sender.publish(event.with_cc(["location.1", "profile.2"]));
//!
//! // At shutdown: publishers flush their queue
//! rabbitmq.shutdown();
//! rabbitmq.wait_closed(std::time::Duration::from_secs(5)).await;
//! # }
//! ```
//!
//! Messages carry the trace context of the span they were published in, so
//! consumers continue its trace. Payloads are never logged.

#[macro_use]
extern crate tracing;

mod attributes;
mod connection;
mod consumer;
mod error;
mod metrics;
mod propagation;
mod publisher;
mod queue;
mod worker;

pub use attributes::*;
pub use connection::{BrokerTarget, RabbitMQWorkerManager};
pub use consumer::{Consumer, DeliveryHandler};
pub use error::{PublishError, RabbitMQError};
pub use publisher::{
	MessageDeliveryResult,
	OutgoingMessage,
	Publisher,
	RmqSender,
	publish_confirmed,
};
pub use worker::{RmqWorker, ShutdownSignalReceiver};

const TARGET: &str = otel::build_target!("worker", "rabbitmq");
