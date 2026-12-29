use serde::{Deserialize, Serialize};

use crate::ZoneId;
use crate::location::LocationRef;

/// A ground plan as it was, without the drawing itself
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct GroundPlanSnapshot {
	pub name:     String,
	/// Width of the SVG coordinate system the areas are drawn in
	pub width:    f64,
	/// Height of the SVG coordinate system the areas are drawn in
	pub height:   f64,
	/// The zones that have an area on it
	pub zone_ids: Vec<ZoneId>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct GroundPlanCreated {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	pub ground_plan:  GroundPlanSnapshot,
}

/// A ground plan was renamed, or its areas were drawn again
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct GroundPlanUpdated {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	pub before:       GroundPlanSnapshot,
	pub after:        GroundPlanSnapshot,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct GroundPlanDeleted {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	pub ground_plan:  GroundPlanSnapshot,
}
