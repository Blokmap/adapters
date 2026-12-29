use serde::{Deserialize, Serialize};

use crate::ProfileId;

/// What a penalty is for
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum PenaltyType {
	MissedReservation,
}

/// A profile got a penalty (the subject)
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PenaltyCreated {
	pub profile_id:   ProfileId,
	pub penalty_type: PenaltyType,
}
