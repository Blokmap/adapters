use serde::{Deserialize, Serialize};

use crate::TranslatedText;

/// A tag as it was
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TagSnapshot {
	pub slug:            String,
	pub name:            TranslatedText,
	pub icon:            Option<String>,
	pub is_quick_filter: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TagCreated {
	pub tag: TagSnapshot,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TagUpdated {
	pub before: TagSnapshot,
	pub after:  TagSnapshot,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TagDeleted {
	pub tag: TagSnapshot,
}
