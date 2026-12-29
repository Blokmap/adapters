use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CacheRecreated {
	pub name:         String,
	pub max_capacity: u64,
	pub tti:          Option<std::time::Duration>,
	pub ttl:          Option<std::time::Duration>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CacheFlushed {
	pub name: String,
}
