use serde::{Deserialize, Serialize};

use crate::TranslatedText;

/// A field of study as it was
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct FieldOfStudySnapshot {
	pub name: TranslatedText,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct FieldOfStudyUpdated {
	pub before: FieldOfStudySnapshot,
	pub after:  FieldOfStudySnapshot,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct FieldOfStudyDeleted {
	pub field_of_study: FieldOfStudySnapshot,
}
