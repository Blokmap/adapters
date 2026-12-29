use serde::{Deserialize, Serialize};

use crate::{FieldOfStudyId, InterestId, ProfileId};

/// The fields of study of a profile (the subject) were replaced
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProfileFieldsOfStudyUpdated {
	pub field_of_study_ids: Vec<FieldOfStudyId>,
}

/// The interests of a profile (the subject) were replaced
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProfileInterestsUpdated {
	pub interest_ids: Vec<InterestId>,
}

/// A profile (the subject) sent a friend request
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProfileFriendRequested {
	pub addressee_id: ProfileId,
}

/// A profile (the subject) accepted a friend request, or sent one to a
/// profile that had sent it one
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProfileFriendAccepted {
	pub requester_id: ProfileId,
}

/// A profile (the subject) removed a friend, or declined or cancelled a
/// friend request
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProfileFriendRemoved {
	pub other_id:     ProfileId,
	/// Whether they were friends, rather than a request
	pub was_accepted: bool,
}
