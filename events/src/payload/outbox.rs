use jiff::civil::Date;
use serde::{Deserialize, Serialize};

/// A producer counted the events of a day (the subject), so the events
/// service can tell whether it got all of them
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OutboxDayCounted {
	/// The day in UTC
	pub day:   Date,
	/// How many events in the outbox occurred on that day, published or not
	pub count: i64,
}
