use serde::{Deserialize, Serialize};

use crate::location::LocationRef;
use crate::{LocationId, ZoneId};

/// A new image was stored for an owner
///
/// For an uploaded file this is emitted before the file itself is sent to the
/// image service. If that upload fails, an [`ImageDeleted`] caused by this
/// event follows
///
/// ```json
/// {
///   "locationId": "0193…", "institutionId": "0193…",
///   "owner": {"type": "location", "id": "0193…", "index": 2}, "kind": "file"
/// }
/// ```
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ImageUploaded {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	pub owner:        ImageOwner,
	pub kind:         ImageKind,
}

/// The entity an image belongs to
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum ImageOwner {
	Zone { id: ZoneId },
	Location { id: LocationId, index: i32 },
}

/// Where the bytes of an image live
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum ImageKind {
	/// A file stored by the image service
	File,
	/// An external URL
	Url,
}

impl ImageKind {
	/// The value of the `blokmap.image.kind` attribute
	#[inline]
	#[must_use]
	pub const fn as_str(self) -> &'static str {
		match self {
			Self::File => "file",
			Self::Url => "url",
		}
	}
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ImageDeleted {
	#[serde(flatten)]
	pub location_ref: LocationRef,
	/// What the image belonged to
	pub owner:        ImageOwner,
}
