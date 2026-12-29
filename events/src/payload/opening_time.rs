use jiff::Timestamp;
use jiff::civil::{Date, Time};
use serde::{Deserialize, Serialize};

use crate::OpeningTimeSequenceId;
use crate::location::LocationRef;

/// An opening time as it was
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OpeningTimeSnapshot {
	/// The opening times it is changed along with, if any
	pub sequence_id: Option<OpeningTimeSequenceId>,
	/// Its day and times, in the time zone of the location
	pub day:         Date,
	pub start_time:  Time,
	pub end_time:    Time,
	/// The moment it starts
	pub starts_at:   Timestamp,
	/// The moment it ends
	pub ends_at:     Timestamp,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OpeningTimeCreated {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	pub opening_time: OpeningTimeSnapshot,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OpeningTimeUpdated {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	pub before:       OpeningTimeSnapshot,
	pub after:        OpeningTimeSnapshot,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OpeningTimeDeleted {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	pub opening_time: OpeningTimeSnapshot,
}
