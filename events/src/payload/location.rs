//! Events about a location, one per change (the subject)
//!
//! Each of them, and each event about something at a location, carries a
//! [`LocationRef`]: which location it is and whose, so a consumer needs no
//! earlier event to tell who may see it

use jiff::Timestamp;
use serde::{Deserialize, Serialize};

use crate::{
	ImageId,
	InstitutionId,
	LocationId,
	ProfileId,
	TagId,
	TranslatedText,
};

/// Which location something happened at, and whose that location is
///
/// ```json
/// { "locationId": "0193…", "institutionId": "0193…" }
/// ```
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LocationRef {
	pub location_id:    LocationId,
	/// The institution of the location once this happened, if it has one
	pub institution_id: Option<InstitutionId>,
}

/// A location as it was, without its secrets
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct LocationSnapshot {
	pub name:                      String,
	pub description:               TranslatedText,
	pub excerpt:                   TranslatedText,
	pub institution_id:            Option<InstitutionId>,
	/// The IANA name of its time zone, eg. `Europe/Brussels`
	pub timezone:                  String,
	pub is_visible:                bool,
	pub street:                    String,
	pub number:                    String,
	pub zip:                       String,
	pub city:                      String,
	pub country:                   String,
	pub latitude:                  f64,
	pub longitude:                 f64,
	/// How many weeks ahead of its window an opening time can be reserved
	pub reservation_window_length: i16,
	/// How long before each window its waiting room opens
	pub waiting_room_seconds:      i64,
	/// Whether visitors have to check their reservations in, at any zone
	pub is_reservation_scannable:  bool,
	pub check_in:                  CheckInWindow,
	pub approved_at:               Option<Timestamp>,
	pub approved_by:               Option<ProfileId>,
	pub rejected_at:               Option<Timestamp>,
	pub rejected_by:               Option<ProfileId>,
	pub rejected_reason:           Option<String>,
}

impl LocationSnapshot {
	#[inline]
	#[must_use]
	pub const fn is_approved(&self) -> bool { self.approved_at.is_some() }
}

/// The check-in period of a location, as offsets from the start of a slot, in
/// seconds, as the location stores them
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CheckInWindow {
	pub period_start_seconds: i64,
	pub period_end_seconds:   i64,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct LocationCreated {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	pub location:     LocationSnapshot,
}

/// A location or its booking rules changed
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct LocationUpdated {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	pub before:       LocationSnapshot,
	pub after:        LocationSnapshot,
}

/// A location was deleted, along with everything that belonged to it
///
/// Its zones, images and translations are deleted with their own events,
/// caused by this one. Its reservations, opening times, reservation windows,
/// ground plans, tags and search terms go with it without one
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct LocationDeleted {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	pub location:     LocationSnapshot,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct LocationApproved {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	/// The location once it was approved
	pub location:     LocationSnapshot,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct LocationRejected {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	/// The location once it was rejected, with the reason
	pub location:     LocationSnapshot,
}

/// A location is neither approved nor rejected anymore
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct LocationApprovalReset {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	pub location:     LocationSnapshot,
}

/// The secret in the QR codes of a location was replaced
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LocationSecretRotated {
	#[serde(flatten)]
	pub location_ref: LocationRef,
}

/// The tags of a location were replaced by these
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LocationTagsUpdated {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	pub tag_ids:      Vec<TagId>,
}

/// The images of a location were reordered, these are its images in their new
/// order
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LocationImagesReordered {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	pub image_ids:    Vec<ImageId>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LocationSearchTermCreated {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	pub term:         String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LocationSearchTermUpdated {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	pub old_term:     String,
	pub term:         String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LocationSearchTermDeleted {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	pub term:         String,
}
