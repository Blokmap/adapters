//! Workers: anything that works on a channel of the shared connection, and
//! the runner that keeps one working across reconnects

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use error_type::ErrorType;
use lapin::{Channel, Connection};
use opentelemetry_semantic_conventions::attribute::ERROR_TYPE;
use tokio::sync::watch;
use tokio::time::Instant;
use tracing::Level;

use crate::error::RabbitMQError;
use crate::{RABBITMQ_WORKER, TARGET};

/// A run that lasted this long was healthy: the backoff starts over
const HEALTHY_RUN: Duration = Duration::from_secs(30);

/// Anything that works on a RabbitMQ channel: publish, consume, or both
///
/// The runner opens a channel on the shared connection, calls
/// [`setup`](Self::setup), then [`run`](Self::run). When either fails, the
/// worker gets a fresh channel (on a fresh connection if that was lost) and
/// is set up again, after a backoff. It stops once `run` returns `Ok`.
///
/// [`Publisher`](crate::Publisher) and
/// [`Consumer`](crate::Consumer) cover the common cases.
pub trait RmqWorker: Send + 'static {
	/// A low-cardinality name for logs and metrics, eg. `notifications`
	fn name(&self) -> &'static str;

	/// Prepare a new channel, eg. declare queues or enable publisher
	/// confirms. Called on every new channel: the first, and the one after
	/// every failure or reconnect.
	fn setup(
		&mut self,
		channel: &Channel,
	) -> impl Future<Output = Result<(), RabbitMQError>> + Send;

	/// Work until the channel fails (`Err`), or until shutdown (`Ok`)
	fn run(
		&mut self,
		channel: &Channel,
		shutdown_rx: &mut ShutdownSignalReceiver,
	) -> impl Future<Output = Result<(), RabbitMQError>> + Send;
}

/// Signalled when the RabbitMQ handle shuts down
#[derive(Clone, Debug)]
pub struct ShutdownSignalReceiver(watch::Receiver<bool>);

impl ShutdownSignalReceiver {
	pub(crate) fn new(receiver: watch::Receiver<bool>) -> Self {
		Self(receiver)
	}

	/// Resolves once a shutdown was signalled
	///
	/// Cancel safe
	pub async fn wait(&mut self) {
		// Without a handle left, no one can signal it: that is a shutdown
		let _ = self.0.wait_for(|&shutdown| shutdown).await;
	}

	/// Whether shutdown was signalled
	#[inline]
	#[must_use]
	pub fn is_signalled(&self) -> bool { *self.0.borrow() }
}

/// Exponential backoff between attempts, from 1 s up to 32 s
#[derive(Debug)]
pub(crate) struct Backoff {
	failures: u32,
}

impl Backoff {
	const MAX: Duration = Duration::from_secs(32);
	const MIN: Duration = Duration::from_secs(1);

	pub(crate) fn new() -> Self { Self { failures: 0 } }

	/// The delay before the next attempt
	pub(crate) fn next_delay(&mut self) -> Duration {
		self.failures = self.failures.saturating_add(1);

		Self::after(self.failures)
	}

	pub(crate) fn reset(&mut self) { self.failures = 0; }

	/// The delay before retrying something that failed `failures` times in a
	/// row
	pub(crate) fn after(failures: u32) -> Duration {
		let factor = 2u32.saturating_pow(failures.saturating_sub(1));

		Self::MIN.saturating_mul(factor).min(Self::MAX)
	}
}

/// The current connection, [`None`] while there is none
pub(crate) type ConnectionReceiver = watch::Receiver<Option<Arc<Connection>>>;

/// Wait for a connection that is up
///
/// Returns [`None`] if the supervisor is gone. Cancel safe.
pub(crate) async fn wait_for_connection(
	connection_rx: &mut ConnectionReceiver,
) -> Option<Arc<Connection>> {
	connection_rx
		.wait_for(|connection| {
			connection
				.as_ref()
				.is_some_and(|connection| connection.status().connected())
		})
		.await
		.ok()
		.and_then(|connection| connection.clone())
}

/// Keeps track of the running workers, and logs a worker that panicked
pub(crate) struct LiveGuard {
	pub(crate) live_count_tx: Arc<watch::Sender<usize>>,
	pub(crate) name:          &'static str,
}

impl LiveGuard {
	pub(crate) fn new(
		live_count_tx: Arc<watch::Sender<usize>>,
		name: &'static str,
	) -> Self {
		live_count_tx.send_modify(|count| *count += 1);

		Self { live_count_tx, name }
	}
}

impl Drop for LiveGuard {
	fn drop(&mut self) {
		self.live_count_tx
			.send_modify(|count| *count = count.saturating_sub(1));

		if std::thread::panicking() {
			event!(
				name: "rabbitmq.worker_panicked",
				target: TARGET,
				Level::ERROR,
				{RABBITMQ_WORKER} = self.name,
				"RabbitMQ worker {} panicked, it is not restarted",
				self.name,
			);
		}
	}
}

/// What stage a [worker](RmqWorker) was in when an event occurred
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WorkerStage {
	Channel,
	Setup,
	Run,
}

/// Keep a worker working: on a fresh channel whenever it fails, after a
/// backoff, until it stops or shutdown. A worker that fails after shutdown
/// is not restarted.
pub(crate) async fn maintain_worker<W: RmqWorker>(
	mut worker: W,
	mut connection_rx: ConnectionReceiver,
	mut shutdown_rx: ShutdownSignalReceiver,
	_guard: LiveGuard,
) {
	let name = worker.name();
	let mut backoff = Backoff::new();

	loop {
		// A worker that is connected at shutdown still gets to finish, eg. to
		// flush its queue
		let connection = tokio::select! {
			biased;
			connection = wait_for_connection(&mut connection_rx) => connection,
			() = shutdown_rx.wait() => None,
		};

		let Some(connection) = connection else {
			event!(
				target: TARGET,
				Level::DEBUG,
				{RABBITMQ_WORKER} = name,
				"RabbitMQ worker {name} stopped without a connection",
			);
			return;
		};

		let started = Instant::now();
		let result =
			drive_worker(&mut worker, &connection, &mut shutdown_rx).await;
		drop(connection);

		let (stage, error) = match result {
			Ok(()) => {
				event!(
					target: TARGET,
					Level::DEBUG,
					{RABBITMQ_WORKER} = name,
					"RabbitMQ worker {name} stopped",
				);
				return;
			},
			Err(failure) => failure,
		};

		if started.elapsed() >= HEALTHY_RUN {
			backoff.reset();
		}

		let delay = backoff.next_delay();
		log_failure(name, stage, &error, delay, shutdown_rx.is_signalled());

		if shutdown_rx.is_signalled() {
			return;
		}

		tokio::select! {
			() = tokio::time::sleep(delay) => {},
			() = shutdown_rx.wait() => return,
		}
	}
}

/// Open a channel, set the worker up on it, and run it
async fn drive_worker<W: RmqWorker>(
	worker: &mut W,
	connection: &Connection,
	shutdown_rx: &mut ShutdownSignalReceiver,
) -> Result<(), (WorkerStage, RabbitMQError)> {
	let channel = connection
		.create_channel()
		.await
		.map_err(|e| (WorkerStage::Channel, e.into()))?;

	worker.setup(&channel).await.map_err(|e| (WorkerStage::Setup, e))?;

	event!(
		name: "rabbitmq.worker_ready",
		target: TARGET,
		Level::INFO,
		{RABBITMQ_WORKER} = worker.name(),
		"RabbitMQ worker {} is ready",
		worker.name(),
	);

	// The channel closes when dropped
	worker.run(&channel, shutdown_rx).await.map_err(|e| (WorkerStage::Run, e))
}

/// Log why a worker failed
///
/// A setup that fails on a connection that is still up won't fix itself by
/// waiting, eg. a queue declared with other arguments: that is an error.
/// Anything else is expected while the broker restarts.
fn log_failure(
	name: &'static str,
	stage: WorkerStage,
	error: &RabbitMQError,
	delay: Duration,
	is_shutting_down: bool,
) {
	let retry = if is_shutting_down {
		String::from("not retrying during shutdown")
	} else {
		format!("retrying in {}s", delay.as_secs())
	};

	let is_config_error = stage == WorkerStage::Setup
		&& matches!(
			error,
			RabbitMQError::Lapin(e) if e.is_amqp_soft_error(),
		);

	if is_config_error {
		event!(
			name: "rabbitmq.setup_failed",
			target: TARGET,
			Level::ERROR,
			{RABBITMQ_WORKER} = name,
			{ERROR_TYPE} = error.error_type(),
			"RabbitMQ worker {name} could not be set up, {retry}: {error}",
		);
	} else {
		event!(
			name: "rabbitmq.worker_failed",
			target: TARGET,
			Level::WARN,
			{RABBITMQ_WORKER} = name,
			{ERROR_TYPE} = error.error_type(),
			"RabbitMQ worker {name} failed, {retry}: {error}",
		);
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn backoff_doubles_up_to_the_max_and_resets() {
		let mut backoff = Backoff::new();

		let delays: Vec<u64> =
			(0..8).map(|_| backoff.next_delay().as_secs()).collect();
		assert_eq!(delays, [1, 2, 4, 8, 16, 32, 32, 32]);

		backoff.reset();
		assert_eq!(backoff.next_delay(), Duration::from_secs(1));
	}

	#[tokio::test]
	async fn shutdown_signal_follows_the_sender() {
		let (sender, receiver) = watch::channel(false);
		let mut signal = ShutdownSignalReceiver::new(receiver);

		assert!(!signal.is_signalled());

		sender.send_replace(true);
		signal.wait().await;
		assert!(signal.is_signalled());
	}

	#[tokio::test]
	async fn a_dropped_handle_counts_as_shutdown() {
		let (sender, receiver) = watch::channel(false);
		let mut signal = ShutdownSignalReceiver::new(receiver);

		drop(sender);
		signal.wait().await;
	}

	#[test]
	fn the_live_guard_counts_workers() {
		let live = Arc::new(watch::Sender::new(0));

		let first = LiveGuard::new(live.clone(), "a");
		let second = LiveGuard::new(live.clone(), "b");
		assert_eq!(*live.borrow(), 2);

		drop(first);
		drop(second);
		assert_eq!(*live.borrow(), 0);
	}
}
