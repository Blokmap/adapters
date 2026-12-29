//! Reservation events, one per reservation (the subject)
//!
//! Every one carries a [`ReservationRef`]: whose reservation it is, where and
//! when, so a consumer needs no earlier event to act on it. A reservation is
//! [requested](ReservationRequested), then [created](ReservationCreated) on a
//! seat or [rejected](ReservationRejected) by the reservation worker; later
//! changes of its state are [updates](ReservationUpdated)

use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::location::CheckInWindow;
use crate::{
	FieldOfStudyId,
	InstitutionId,
	LocationId,
	OpeningTimeId,
	ProfileId,
	ZoneId,
};

/// The state of a reservation
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum ReservationState {
	/// Waits for the draw at the end of a waiting room
	Queued,
	/// Waits to be placed first come, first served
	Pending,
	/// Has a place
	Created,
	/// Didn't get a place
	Rejected,
	/// Was cancelled by the user
	Cancelled,
	/// Was checked in
	Present,
	/// Wasn't checked in in time
	Absent,
}

/// Whose reservation it is, where and when
///
/// ```json
/// {
///   "profileId": "0193…", "locationId": "0193…", "institutionId": "0193…",
///   "zoneId": 12, "openingTimeId": 345,
///   "startsAt": "2027-01-15T08:00:00Z", "endsAt": "2027-01-15T12:00:00Z"
/// }
/// ```
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ReservationRef {
	pub profile_id:      ProfileId,
	pub location_id:     LocationId,
	/// The institution of the location at the time, if any
	pub institution_id:  Option<InstitutionId>,
	/// The zone it is placed in, [`None`] while it isn't placed (queued,
	/// pending or rejected): until then its zone is only provisional
	pub zone_id:         Option<ZoneId>,
	pub opening_time_id: OpeningTimeId,
	/// When its slot starts
	pub starts_at:       Timestamp,
	/// When its slot ends
	pub ends_at:         Timestamp,
}

/// How the reservation worker places a reservation
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum ReservationMode {
	/// In the draw at the end of a waiting room
	Draw,
	/// First come, first served
	Live,
}

impl ReservationMode {
	/// The mode of a reservation that waits in a state: queued ones wait for
	/// the draw, the others are placed live
	#[inline]
	#[must_use]
	pub const fn of(state: ReservationState) -> Self {
		match state {
			ReservationState::Queued => Self::Draw,
			_ => Self::Live,
		}
	}
}

/// The settings of a zone that a placement depends on, as they were then
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ZoneFacts {
	pub seat_count:          i32,
	/// The seats kept for the members of the location's institution
	pub member_seat_count:   i32,
	/// Whether reservations get a seat number
	pub has_seat_assignment: bool,
	/// When reservations can be checked in, [`None`] if the location doesn't
	/// check them in
	pub check_in:            Option<CheckInWindow>,
}

/// A reservation was requested, and waits for the reservation worker to place
/// it ([`ReservationCreated`]) or reject it ([`ReservationRejected`])
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ReservationRequested {
	#[serde(flatten)]
	pub reservation:        ReservationRef,
	pub mode:               ReservationMode,
	/// The profile the request was made for, which may have reserved for its
	/// friends (the other profiles of the request) too
	pub requester_id:       ProfileId,
	/// The request the reservation belongs to: the reservation worker places
	/// all of its reservations, or none
	pub correlation_id:     Option<Uuid>,
	/// Whether the profile was a member of the institution, so it may take the
	/// seats kept for its members
	pub is_member:          bool,
	/// What the profile studied at the time
	pub field_of_study_ids: Vec<FieldOfStudyId>,
	/// The zones the request prefers, in order
	pub zone_preferences:   Vec<ZoneId>,
}

/// The reservation worker placed a requested reservation
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ReservationCreated {
	#[serde(flatten)]
	pub reservation:        ReservationRef,
	pub mode:               ReservationMode,
	pub seat_number:        Option<i32>,
	pub correlation_id:     Option<Uuid>,
	/// Whether the profile was a member of the institution when it requested
	/// the reservation
	pub is_member:          bool,
	/// What the profile studied when it requested the reservation
	pub field_of_study_ids: Vec<FieldOfStudyId>,
	/// When the reservation was requested
	pub requested_at:       Timestamp,
	/// The zone it was placed in, as it was then
	pub zone:               ZoneFacts,
}

/// The reservation worker could not place a requested reservation
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ReservationRejected {
	#[serde(flatten)]
	pub reservation:    ReservationRef,
	pub mode:           ReservationMode,
	pub correlation_id: Option<Uuid>,
	/// Whether the profile was a member of the institution when it requested
	/// the reservation
	pub is_member:      bool,
	/// When the reservation was requested
	pub requested_at:   Timestamp,
}

/// The state of a reservation changed after it was placed: eg. it was
/// cancelled, checked in, marked absent, queued again by a late check-in, or
/// moved by the reservation worker
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ReservationUpdated {
	#[serde(flatten)]
	pub reservation:  ReservationRef,
	pub from:         ReservationState,
	pub to:           ReservationState,
	pub seat_number:  Option<i32>,
	/// The zone it was in before, if this change moved it to another one
	pub from_zone_id: Option<ZoneId>,
}

/// A reservation was deleted
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ReservationDeleted {
	#[serde(flatten)]
	pub reservation: ReservationRef,
	/// Its state when it was deleted
	pub state:       ReservationState,
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn modes_follow_the_waiting_state() {
		assert_eq!(
			ReservationMode::of(ReservationState::Queued),
			ReservationMode::Draw
		);
		assert_eq!(
			ReservationMode::of(ReservationState::Pending),
			ReservationMode::Live
		);
	}
}
