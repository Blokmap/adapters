use jiff::civil::Time;
use serde::{Deserialize, Serialize};

use crate::location::LocationRef;

/// A reservation window as it was: the weekly moment at which opening times
/// can be reserved
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ReservationWindowSnapshot {
	/// The day of the week, with monday as 0
	pub weekday:    i16,
	/// When it opens, in the time zone of the location
	pub start_time: Time,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ReservationWindowCreated {
	#[serde(flatten)]
	pub location_ref:       LocationRef,
	pub reservation_window: ReservationWindowSnapshot,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ReservationWindowDeleted {
	#[serde(flatten)]
	pub location_ref:       LocationRef,
	pub reservation_window: ReservationWindowSnapshot,
}
