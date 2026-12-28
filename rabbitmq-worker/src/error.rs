//! What can go wrong talking to RabbitMQ, with low-cardinality `error.type`
//! values for each

use error_type::ErrorType;
use lapin::ErrorKind;
use lapin::protocol::{AMQPErrorKind, AMQPHardError, AMQPSoftError};
use thiserror::Error;

/// Why a worker stopped working on its channel. The worker then gets a fresh
/// channel, on a fresh connection if needed, and is set up again.
#[derive(Debug, Error)]
pub enum RabbitMQError {
	#[error(transparent)]
	Lapin(#[from] lapin::Error),
	/// The broker cancelled a consumer, eg. because its queue was deleted
	#[error("the broker cancelled the consumer")]
	ConsumerCancelled,
	/// Any other failure of a custom worker
	#[error(transparent)]
	Other(Box<dyn std::error::Error + Send + Sync>),
}

impl ErrorType for RabbitMQError {
	fn error_type(&self) -> &'static str {
		match self {
			Self::Lapin(e) => lapin_error_type(e),
			Self::ConsumerCancelled => "rabbitmq_consumer_cancelled",
			Self::Other(_) => "rabbitmq_worker_failed",
		}
	}
}

/// Why [`RmqSender::publish`](crate::RmqSender::publish) refused a message.
/// It is logged and counted when refused, so callers may ignore it.
#[derive(Clone, Copy, Debug, Error, ErrorType, PartialEq, Eq)]
pub enum PublishError {
	/// The queue of the publisher is full: the broker has been unreachable
	/// for a while, or can't keep up
	#[error("the publisher queue is full")]
	#[error_type = "rabbitmq_queue_full"]
	QueueFull,
	/// The publisher is shutting down, or stopped
	#[error("the publisher is shut down")]
	#[error_type = "rabbitmq_shut_down"]
	ShutDown,
	/// The exchange or a routing key of the message is longer than 255 bytes
	/// or contains NUL, so it can never be sent
	#[error("the {0} of the message is not a valid AMQP short string")]
	#[error_type = "rabbitmq_invalid_message"]
	Invalid(&'static str),
}

impl PublishError {
	/// The `blokmap.rabbitmq.drop.reason` of a message refused this way
	pub(crate) fn drop_reason(self) -> &'static str {
		match self {
			Self::QueueFull => "queue_full",
			Self::ShutDown => "shutdown",
			Self::Invalid(_) => "invalid",
		}
	}
}

/// The `error.type` of a lapin error: what kind of failure it is, and for
/// errors the broker sent, which one
pub(crate) fn lapin_error_type(error: &lapin::Error) -> &'static str {
	match error.kind() {
		ErrorKind::ChannelsLimitReached => "rabbitmq_channels_limit_reached",
		ErrorKind::InvalidProtocolVersion(_) => {
			"rabbitmq_invalid_protocol_version"
		},
		ErrorKind::InvalidChannel(_) | ErrorKind::InvalidChannelState(..) => {
			"rabbitmq_channel_closed"
		},
		ErrorKind::InvalidConnectionState(_) => "rabbitmq_connection_closed",
		ErrorKind::IOError(_) => "rabbitmq_io",
		ErrorKind::RuntimeShutdownError(_) => "rabbitmq_runtime_shutdown",
		ErrorKind::ParsingError(_) => "rabbitmq_parsing",
		ErrorKind::SerialisationError(_) => "rabbitmq_serialisation",
		ErrorKind::AuthProviderError(_) => "rabbitmq_auth",
		ErrorKind::MissingHeartbeatError => "rabbitmq_heartbeat_timeout",
		ErrorKind::ProtocolError(e) => {
			match e.kind() {
				AMQPErrorKind::Soft(e) => soft_error_type(e),
				AMQPErrorKind::Hard(e) => hard_error_type(e),
			}
		},
		_ => "rabbitmq_error",
	}
}

/// Channel errors the broker sent
fn soft_error_type(error: &AMQPSoftError) -> &'static str {
	match error {
		AMQPSoftError::CONTENTTOOLARGE => "rabbitmq_content_too_large",
		AMQPSoftError::NOROUTE => "rabbitmq_no_route",
		AMQPSoftError::NOCONSUMERS => "rabbitmq_no_consumers",
		AMQPSoftError::ACCESSREFUSED => "rabbitmq_access_refused",
		AMQPSoftError::NOTFOUND => "rabbitmq_not_found",
		AMQPSoftError::RESOURCELOCKED => "rabbitmq_resource_locked",
		AMQPSoftError::PRECONDITIONFAILED => "rabbitmq_precondition_failed",
	}
}

/// Connection errors the broker sent
fn hard_error_type(error: &AMQPHardError) -> &'static str {
	match error {
		AMQPHardError::CONNECTIONFORCED => "rabbitmq_connection_forced",
		AMQPHardError::INVALIDPATH => "rabbitmq_invalid_vhost",
		AMQPHardError::NOTALLOWED => "rabbitmq_not_allowed",
		AMQPHardError::RESOURCEERROR => "rabbitmq_resource_error",
		AMQPHardError::INTERNALERROR => "rabbitmq_internal_error",
		AMQPHardError::FRAMEERROR
		| AMQPHardError::SYNTAXERROR
		| AMQPHardError::COMMANDINVALID
		| AMQPHardError::CHANNELERROR
		| AMQPHardError::UNEXPECTEDFRAME
		| AMQPHardError::NOTIMPLEMENTED => "rabbitmq_protocol_error",
	}
}

#[cfg(test)]
mod tests {
	use std::io;
	use std::sync::Arc;

	use lapin::protocol::AMQPError;
	use lapin::types::ShortString;

	use super::*;

	fn protocol_error(kind: AMQPErrorKind) -> lapin::Error {
		ErrorKind::ProtocolError(AMQPError::new(
			kind,
			ShortString::from("reason"),
		))
		.into()
	}

	#[test]
	fn lapin_errors_have_low_cardinality_types() {
		let io: lapin::Error =
			ErrorKind::IOError(Arc::new(io::Error::other("connection reset")))
				.into();
		let heartbeat: lapin::Error = ErrorKind::MissingHeartbeatError.into();

		assert_eq!(RabbitMQError::from(io).error_type(), "rabbitmq_io");
		assert_eq!(
			RabbitMQError::from(heartbeat).error_type(),
			"rabbitmq_heartbeat_timeout"
		);
		assert_eq!(
			RabbitMQError::from(protocol_error(AMQPErrorKind::Soft(
				AMQPSoftError::NOTFOUND
			)))
			.error_type(),
			"rabbitmq_not_found"
		);
		assert_eq!(
			RabbitMQError::from(protocol_error(AMQPErrorKind::Hard(
				AMQPHardError::CONNECTIONFORCED
			)))
			.error_type(),
			"rabbitmq_connection_forced"
		);
		assert_eq!(
			RabbitMQError::ConsumerCancelled.error_type(),
			"rabbitmq_consumer_cancelled"
		);
	}

	#[test]
	fn publish_errors_have_drop_reasons() {
		assert_eq!(PublishError::QueueFull.drop_reason(), "queue_full");
		assert_eq!(PublishError::ShutDown.drop_reason(), "shutdown");
		assert_eq!(PublishError::Invalid("exchange").drop_reason(), "invalid");
		assert_eq!(
			PublishError::Invalid("routing key").error_type(),
			"rabbitmq_invalid_message"
		);
	}
}
