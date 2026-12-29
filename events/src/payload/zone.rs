use jiff::civil::Date;
use serde::{Deserialize, Serialize};

use crate::location::LocationRef;
use crate::{ImageId, TranslatedText};

/// A zone as it was, without its secret
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ZoneSnapshot {
	pub name:                TranslatedText,
	pub description:         Option<TranslatedText>,
	pub image_id:            Option<ImageId>,
	pub seat_count:          i32,
	/// The seats kept for the members of the location's institution
	pub member_seat_count:   i32,
	/// Whether reservations get a seat number
	pub has_seat_assignment: bool,
	/// The first day the zone serves the opening times of its location
	pub active_from:         Date,
	/// The day from which the zone no longer serves opening times, if any
	pub active_until:        Option<Date>,
	/// The first day the zone takes reservations, if it takes any
	pub reservable_from:     Option<Date>,
	/// The day from which the zone no longer takes reservations, if any
	pub reservable_until:    Option<Date>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ZoneCreated {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	pub zone:         ZoneSnapshot,
}

/// A zone changed, also if only its name or description did
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ZoneUpdated {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	pub before:       ZoneSnapshot,
	pub after:        ZoneSnapshot,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ZoneDeleted {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	pub zone:         ZoneSnapshot,
}

/// The secret in the QR codes of a zone was replaced
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ZoneSecretRotated {
	#[serde(flatten)]
	pub location_ref: LocationRef,
}
