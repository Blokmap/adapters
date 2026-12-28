//! The supervised connection every worker shares

use std::ops::ControlFlow;
use std::pin::pin;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures::StreamExt;
use lapin::types::{LongString, ShortString};
use lapin::{Connection, ConnectionProperties, Event};
use opentelemetry_semantic_conventions::attribute::{
	ERROR_TYPE,
	SERVER_ADDRESS,
	SERVER_PORT,
};
use tokio::sync::watch;
use tokio::time::{Instant, MissedTickBehavior};
use tracing::Level;
use url::Url;

use crate::TARGET;
use crate::error::lapin_error_type;
use crate::metrics::METRICS;
use crate::worker::{
	Backoff,
	LiveGuard,
	RmqWorker,
	ShutdownSignalReceiver,
	maintain_worker,
	wait_for_connection,
};

/// A connection that lasted at least this long was healthy: the backoff
/// starts over
const HEALTHY_CONNECTION: Duration = Duration::from_secs(30);

/// How often the supervisor checks the connection is still up, in case it
/// missed the error that closed it
const STATUS_CHECK_INTERVAL: Duration = Duration::from_secs(5);

/// How long closing the connection may take at shutdown
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

/// The broker the process talks to, set by [`RabbitMQWorkerManager::start`]
static BROKER: OnceLock<BrokerTarget> = OnceLock::new();

/// Where the broker lives, as parsed from its URL
///
/// Never contains the credentials of the URL, so it is safe to record in
/// telemetry
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BrokerTarget {
	pub host: String,
	pub port: u16,
}

impl BrokerTarget {
	/// Parse an AMQP URL, best effort: connecting fails with a proper error
	/// later on if it is invalid
	#[must_use]
	pub fn from_url(url: &str) -> Self {
		let Ok(url) = Url::parse(url) else {
			return Self { host: String::from("unknown"), port: 5672 };
		};

		let default_port = if url.scheme() == "amqps" { 5671 } else { 5672 };

		Self {
			host: url.host_str().unwrap_or("localhost").to_owned(),
			port: url.port().unwrap_or(default_port),
		}
	}

	/// The broker of the process, if [`RabbitMQWorkerManager::start`] was
	/// called
	pub(crate) fn get() -> Option<&'static Self> { BROKER.get() }
}

/// Manages RabbitMQ worker tasks
///
/// Keeps one connection up: it reconnects with a backoff whenever the
/// connection is lost, and hands every new connection to the workers, which
/// then set up again on it
///
/// Cheap to clone
#[derive(Clone)]
pub struct RabbitMQWorkerManager(Arc<Inner>);

#[allow(clippy::struct_field_names)]
struct Inner {
	/// Broadcasts new connections upon reconnect
	connection_tx: watch::Sender<Option<Arc<Connection>>>,
	/// Broadcasts shutdown messages
	shutdown_tx:   watch::Sender<bool>,
	/// The count of workers that haven't stopped yet
	live_count_tx: Arc<watch::Sender<usize>>,
}

impl RabbitMQWorkerManager {
	/// Connect to the broker at `url` in the background, as
	/// `connection_name` (shown in the management UI). Never fails: the
	/// supervisor keeps trying, and workers wait for it.
	#[must_use]
	pub fn start(url: &str, connection_name: &str) -> Self {
		let target = BrokerTarget::from_url(url);
		let _ = BROKER.set(target.clone());

		let properties = ConnectionProperties::default()
			.with_connection_name(LongString::from(connection_name));

		let inner = Arc::new(Inner {
			connection_tx: watch::Sender::new(None),
			shutdown_tx:   watch::Sender::new(false),
			live_count_tx: Arc::new(watch::Sender::new(0)),
		});

		METRICS.set_connected(false);

		tokio::spawn(reconnect_loop(
			inner.clone(),
			url.to_owned(),
			properties,
			target,
		));

		Self(inner)
	}

	/// Run a worker on its own channel, set up again on every new channel,
	/// until it stops or the handle shuts down
	pub fn spawn<W: RmqWorker>(&self, worker: W) {
		let guard = LiveGuard::new(self.0.live_count_tx.clone(), worker.name());

		tokio::spawn(maintain_worker(
			worker,
			self.0.connection_tx.subscribe(),
			ShutdownSignalReceiver::new(self.0.shutdown_tx.subscribe()),
			guard,
		));
	}

	/// Whether the connection is up
	#[must_use]
	pub fn is_connected(&self) -> bool {
		self.0
			.connection_tx
			.borrow()
			.as_ref()
			.is_some_and(|connection| connection.status().connected())
	}

	/// Wait until the connection is up
	pub async fn wait_connected(&self) {
		let mut connection_rx = self.0.connection_tx.subscribe();

		// The handle keeps the sender alive
		let _ = wait_for_connection(&mut connection_rx).await;
	}

	/// Tell the workers to stop: publishers flush their queue first, if
	/// connected. Stops reconnecting.
	pub fn shutdown(&self) { self.0.shutdown_tx.send_replace(true); }

	/// [Shut down](Self::shutdown), wait for the workers to stop for at most
	/// `grace`, then close the connection
	///
	/// Returns whether they all stopped in time
	pub async fn wait_closed(&self, grace: Duration) -> bool {
		self.shutdown();

		let mut live_count_rx = self.0.live_count_tx.subscribe();

		let stopped = tokio::time::timeout(
			grace,
			live_count_rx.wait_for(|&count| count == 0),
		)
		.await
		.is_ok_and(|stopped| stopped.is_ok());

		let connection = self.0.connection_tx.send_replace(None);

		if let Some(connection) = connection
			&& connection.status().connected()
		{
			let closing =
				connection.close(200, ShortString::from("shutting down"));

			let _ = tokio::time::timeout(CLOSE_TIMEOUT, closing).await;
		}

		METRICS.set_connected(false);

		stopped
	}
}

/// Keep reconnecting with backoff until shutdown
async fn reconnect_loop(
	inner: Arc<Inner>,
	url: String,
	properties: ConnectionProperties,
	target: BrokerTarget,
) {
	let mut shutdown_rx =
		ShutdownSignalReceiver::new(inner.shutdown_tx.subscribe());
	let mut backoff = Backoff::new();

	loop {
		let connecting = Connection::connect(&url, properties.clone());

		let connect_result = tokio::select! {
			biased;
			() = shutdown_rx.wait() => return,
			connection = connecting => connection,
		};

		let connection = match connect_result {
			Ok(connection) => connection,
			Err(e) => {
				let delay = backoff.next_delay();

				event!(
					name: "rabbitmq.connect_failed",
					target: TARGET,
					Level::WARN,
					{SERVER_ADDRESS} = target.host,
					{SERVER_PORT} = target.port,
					{ERROR_TYPE} = lapin_error_type(&e),
					"could not connect to RabbitMQ, retrying in {}s: {e}",
					delay.as_secs(),
				);

				sleep_or_shutdown(delay, &mut shutdown_rx).await;
				continue;
			},
		};

		let connection = Arc::new(connection);
		let connected_at = Instant::now();

		let lost_connection_result =
			hold_connection(&inner, &connection, &target, &mut shutdown_rx)
				.await;

		// None implies shutdown
		let Some(error) = lost_connection_result else {
			return;
		};

		inner.connection_tx.send_replace(None);
		METRICS.set_connected(false);

		if connected_at.elapsed() >= HEALTHY_CONNECTION {
			backoff.reset();
		}

		let delay = backoff.next_delay();
		let error_type = error
			.as_ref()
			.map_or("rabbitmq_connection_closed", lapin_error_type);
		let reason = error.map_or_else(
			|| String::from("the connection closed"),
			|e| e.to_string(),
		);

		event!(
			name: "rabbitmq.disconnected",
			target: TARGET,
			Level::WARN,
			{SERVER_ADDRESS} = target.host,
			{SERVER_PORT} = target.port,
			{ERROR_TYPE} = error_type,
			"lost the connection to RabbitMQ, reconnecting in {}s: \
				{reason}",
			delay.as_secs(),
		);

		// Let go of the connection before waiting
		drop(connection);

		sleep_or_shutdown(delay, &mut shutdown_rx).await;
	}
}

/// Hand a new connection to the workers, and watch it until it is lost
///
/// # Returns
/// The error it was lost with, if known, or [`None`] at shutdown, when the
/// connection is left for [`RabbitMQWorkerManager::wait_closed`] to close
async fn hold_connection(
	inner: &Inner,
	connection: &Arc<Connection>,
	target: &BrokerTarget,
	shutdown_rx: &mut ShutdownSignalReceiver,
) -> Option<Option<lapin::Error>> {
	// Listen before checking the status, so no error goes unnoticed
	let mut events = pin!(connection.events_listener());

	if !connection.status().connected() {
		return Some(None);
	}

	event!(
		name: "rabbitmq.connected",
		target: TARGET,
		Level::INFO,
		{SERVER_ADDRESS} = target.host,
		{SERVER_PORT} = target.port,
		"connected to RabbitMQ",
	);

	METRICS.set_connected(true);
	inner.connection_tx.send_replace(Some(connection.clone()));

	let mut status_check = tokio::time::interval(STATUS_CHECK_INTERVAL);
	status_check.set_missed_tick_behavior(MissedTickBehavior::Delay);

	loop {
		tokio::select! {
			() = shutdown_rx.wait() => return None,
			event = events.next() => {
				if let ControlFlow::Break(error) =
					handle_event(event, connection, target)
				{
					return Some(error);
				}
			},
			_ = status_check.tick() => {
				if !connection.status().connected() {
					return Some(None);
				}
			},
		}
	}
}

/// Handle an event of a connection that was up
///
/// # Returns
/// [`ControlFlow::Break`] if the connection is lost, with the error it was
/// lost with, if known
fn handle_event(
	event: Option<Event>,
	connection: &Connection,
	target: &BrokerTarget,
) -> ControlFlow<Option<lapin::Error>> {
	match event {
		// lapin marks the connection errored before telling: an error on a
		// connection that is still up closed a channel, its worker handles
		// that
		Some(Event::Error(e)) if !connection.status().connected() => {
			return ControlFlow::Break(Some(e));
		},
		Some(Event::ConnectionBlocked(reason)) => {
			event!(
				name: "rabbitmq.blocked",
				target: TARGET,
				Level::WARN,
				{SERVER_ADDRESS} = target.host,
				"RabbitMQ blocked publishing on the connection: {reason}",
			);
		},
		Some(Event::ConnectionUnblocked) => {
			event!(
				name: "rabbitmq.unblocked",
				target: TARGET,
				Level::INFO,
				{SERVER_ADDRESS} = target.host,
				"RabbitMQ unblocked publishing on the connection",
			);
		},
		Some(_) => {},
		None => return ControlFlow::Break(None),
	}

	ControlFlow::Continue(())
}

/// Sleep for `delay`, or until shutdown
async fn sleep_or_shutdown(
	delay: Duration,
	shutdown: &mut ShutdownSignalReceiver,
) {
	tokio::select! {
		() = tokio::time::sleep(delay) => {},
		() = shutdown.wait() => {},
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn broker_targets_never_hold_credentials() {
		assert_eq!(
			BrokerTarget::from_url("amqp://user:secret@rabbitmq:5673/%2f"),
			BrokerTarget { host: String::from("rabbitmq"), port: 5673 }
		);
		assert_eq!(
			BrokerTarget::from_url("amqps://user:secret@broker.example"),
			BrokerTarget { host: String::from("broker.example"), port: 5671 }
		);
		assert_eq!(
			BrokerTarget::from_url("amqp://localhost"),
			BrokerTarget { host: String::from("localhost"), port: 5672 }
		);
		assert_eq!(
			BrokerTarget::from_url("not a url"),
			BrokerTarget { host: String::from("unknown"), port: 5672 }
		);
	}

	#[tokio::test]
	async fn workers_stop_without_a_connection_at_shutdown() {
		struct Idle;

		impl RmqWorker for Idle {
			fn name(&self) -> &'static str { "idle" }

			#[allow(clippy::unused_async_trait_impl)]
			async fn setup(
				&mut self,
				_channel: &lapin::Channel,
			) -> Result<(), crate::RabbitMQError> {
				Ok(())
			}

			async fn run(
				&mut self,
				_channel: &lapin::Channel,
				shutdown: &mut ShutdownSignalReceiver,
			) -> Result<(), crate::RabbitMQError> {
				shutdown.wait().await;
				Ok(())
			}
		}

		// Nothing listens there: the worker never gets a connection
		let rabbitmq =
			RabbitMQWorkerManager::start("amqp://127.0.0.1:1/%2f", "test");
		rabbitmq.spawn(Idle);

		assert!(!rabbitmq.is_connected());

		rabbitmq.shutdown();
		assert!(rabbitmq.wait_closed(Duration::from_secs(1)).await);
	}

	#[tokio::test]
	async fn messages_wait_for_an_unreachable_broker_up_to_capacity() {
		let rabbitmq =
			RabbitMQWorkerManager::start("amqp://127.0.0.1:1/%2f", "test");
		let (publisher, sender) = crate::Publisher::new("test", 3);
		rabbitmq.spawn(publisher);

		let message = || crate::OutgoingMessage::new("queue", vec![]);

		for _ in 0..3 {
			sender.publish(message()).unwrap();
		}
		assert_eq!(
			sender.publish(message()),
			Err(crate::PublishError::QueueFull)
		);

		// Without a connection to flush them on, they are dropped
		rabbitmq.shutdown();
		assert!(rabbitmq.wait_closed(Duration::from_secs(1)).await);
		assert_eq!(
			sender.publish(message()),
			Err(crate::PublishError::ShutDown)
		);
	}
}
