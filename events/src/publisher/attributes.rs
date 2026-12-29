use otel::build_attr;

/// Events the publisher claimed for a batch
pub const OUTBOX_CLAIMED_COUNT: &str =
	build_attr!("outbox", "claimed", "count");
/// Published events the outbox cleanup deleted
pub const OUTBOX_DELETED_COUNT: &str =
	build_attr!("outbox", "deleted", "count");
/// How often the broker refused an event before, or it could not be sent
pub const OUTBOX_ATTEMPTS: &str = build_attr!("outbox", "attempts");
