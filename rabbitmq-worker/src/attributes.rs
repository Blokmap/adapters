use otel::build_attr;

pub const MAX_RECORDED_CC: usize = 25;

/// The RabbitMQ worker a telemetry item is about, eg. `notifications`
pub const RABBITMQ_WORKER: &str = build_attr!("rabbitmq", "worker");
/// Why a RabbitMQ publisher dropped a message: `queue_full`, `shutdown`,
/// `invalid` or `refused` (the broker refused it too often)
pub const RABBITMQ_DROP_REASON: &str =
	build_attr!("rabbitmq", "drop", "reason");
/// The extra routing keys of a published message, from its `CC` header. On
/// spans only: they are as high-cardinality as the ids in them
pub const RABBITMQ_CC_ROUTING_KEYS: &str =
	build_attr!("rabbitmq", "cc_routing_keys");
/// How often a consumed message was delivered before: the `x-delivery-count`
/// header of quorum queues, else 1 if the broker marked it redelivered
pub const MESSAGE_DELIVERY_COUNT: &str =
	build_attr!("message", "delivery_count");
