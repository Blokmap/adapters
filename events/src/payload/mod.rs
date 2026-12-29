//! Every event that is published, with its payload
//!
//! # Changing an event
//! Events that were published can't be changed anymore, and consumers read
//! them for up to two years:
//! - A new field must be optional or have a default.
//! - Any other change gets a new type that ends in `.v2`, next to the old one.
//! - A published type is never renamed.
//! - Never use a unit struct as payload. It is written as `null`, which can't
//!   be read anymore once the struct gets a field. Use one without fields.
//! - Never put a name of a person, an email address or a secret in a payload.
//!   Managers can read most of them. This is why entities have a snapshot of
//!   their own here, instead of the model of the producer.

use derive_more::From;
use opentelemetry_semantic_conventions::attribute::{
	CLOUDEVENTS_EVENT_ID,
	CLOUDEVENTS_EVENT_SOURCE,
	CLOUDEVENTS_EVENT_SUBJECT,
	CLOUDEVENTS_EVENT_TYPE,
	USER_ID,
};
use otel::attributes::display_opt;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::Level;

use crate::{ACTOR_NAME, ACTOR_TYPE, AUDIT_TARGET, Event, EventError};

pub mod cache;
pub mod field_of_study;
pub mod ground_plan;
pub mod image;
pub mod location;
pub mod opening_time;
pub mod outbox;
pub mod penalty;
pub mod profile;
pub mod reservation;
pub mod reservation_window;
pub mod tag;
pub mod zone;

/// The payload of an event, of which there is one per type
pub trait EventPayload: Serialize + DeserializeOwned {
	/// The type of its events, eg. `com.blokmap.reservation.created`
	const TYPE: &'static str;
}

/// Who may see an event in the audit log, and how long it stays there
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum AuditCategory {
	/// What visitors do. Only for blokmap admins
	Activity,
	/// What staff changes. Also for the managers of the institution
	Staff,
	/// Logins and accounts. Only for blokmap admins
	Security,
}

/// A text in every language it was translated to
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct TranslatedText {
	pub nl: Option<String>,
	pub en: Option<String>,
	pub fr: Option<String>,
	pub de: Option<String>,
}

/// Defines the event enum and everything that needs one static callsite per
/// type.
#[rustfmt::skip]
macro_rules! events {
    ($( ($level:path, $category:expr): $variant:ident($payload:ty) = $name:literal ),* $(,)?) => {
		/// Any event, with its payload
		// There is only ever one around at a time, so its size doesn't matter
		#[allow(clippy::large_enum_variant)]
        #[derive(Clone, Debug, From, PartialEq)]
        pub enum BlokmapEvent {
            $( $variant($payload), )*
        }

        $(
			impl EventPayload for $payload {
				const TYPE: &'static str = $name;
			}
		)*

        impl BlokmapEvent {
			/// Every type of event
			pub const TYPES: &[&str] = &[ $( $name ),* ];

			/// An example of every type of event as it is published, as
			/// `(type, CloudEvent)`
			pub const SAMPLES: &[(&str, &str)] = &[
				$( ($name, include_str!(concat!("../../samples/", $name, ".json"))), )*
			];

			#[must_use]
            pub const fn type_name(&self) -> &'static str {
                match self { $( Self::$variant(_) => $name, )* }
            }

			/// The category of the event in the audit log, [`None`] if it
			/// doesn't belong there
			#[must_use]
			pub const fn audit_category(&self) -> Option<AuditCategory> {
                match self { $( Self::$variant(_) => $category, )* }
			}

			/// Read the payload of an event from its `(type, data)`
			///
			/// # Errors
			/// Errors if the type is unknown, or the data doesn't fit it
			pub fn read(ty: &str, data: &Value) -> Result<Self, EventError> {
				match ty {
					$( $name => Ok(Self::$variant(<$payload>::deserialize(data)?)), )*
					_ => Err(EventError::UnknownType(ty.to_owned())),
				}
			}

			/// Split [`self`] into `(type, data)`
			#[inline]
			#[must_use]
			pub fn split(&self) -> (&'static str, Value) {
				let data = match self {
					$( Self::$variant(payload) => serde_json::to_value(payload), )*
				};

				let Ok(data) = data else {
					unreachable!("guaranteed to be valid json");
				};

				(self.type_name(), data)
			}
		}

        impl Event {
            /// One audit log line, with the event type as the log record's `EventName`
            pub fn log(&self) {
                match self.ty.as_str() {
                    $(
                        $name => tracing::event!(
							name: $name,
                            target: AUDIT_TARGET,
							$level,
                            message = $name,
                            {CLOUDEVENTS_EVENT_ID} = %self.id,
                            {CLOUDEVENTS_EVENT_TYPE} = $name,
                            {CLOUDEVENTS_EVENT_SOURCE} = %self.source,
                            {CLOUDEVENTS_EVENT_SUBJECT} = self.subject,
                            {ACTOR_TYPE} = self.actor_type,
                            {ACTOR_NAME} = self.actor_name,
                            {USER_ID} = %display_opt(self.actor_id),
                        ),
                    )*
					_ => unreachable!(),
                }
            }
        }
    };
}

const ACTIVITY: Option<AuditCategory> = Some(AuditCategory::Activity);
const STAFF: Option<AuditCategory> = Some(AuditCategory::Staff);

events! {
	(Level::WARN, STAFF): CacheRecreated(cache::CacheRecreated) = "com.blokmap.cache.recreated",
	(Level::WARN, STAFF): CacheFlushed(cache::CacheFlushed) = "com.blokmap.cache.flushed",

	(Level::INFO, STAFF): FieldOfStudyUpdated(field_of_study::FieldOfStudyUpdated) = "com.blokmap.field-of-study.updated",
	(Level::INFO, STAFF): FieldOfStudyDeleted(field_of_study::FieldOfStudyDeleted) = "com.blokmap.field-of-study.deleted",

	(Level::INFO, STAFF): TagCreated(tag::TagCreated) = "com.blokmap.tag.created",
	(Level::INFO, STAFF): TagUpdated(tag::TagUpdated) = "com.blokmap.tag.updated",
	(Level::INFO, STAFF): TagDeleted(tag::TagDeleted) = "com.blokmap.tag.deleted",

	(Level::INFO, STAFF): LocationCreated(location::LocationCreated) = "com.blokmap.location.created",
	(Level::INFO, STAFF): LocationUpdated(location::LocationUpdated) = "com.blokmap.location.updated",
	(Level::INFO, STAFF): LocationDeleted(location::LocationDeleted) = "com.blokmap.location.deleted",
	(Level::INFO, STAFF): LocationApproved(location::LocationApproved) = "com.blokmap.location.approved",
	(Level::INFO, STAFF): LocationRejected(location::LocationRejected) = "com.blokmap.location.rejected",
	(Level::INFO, STAFF): LocationApprovalReset(location::LocationApprovalReset) = "com.blokmap.location.approval.reset",
	(Level::INFO, STAFF): LocationSecretRotated(location::LocationSecretRotated) = "com.blokmap.location.secret.rotated",
	(Level::INFO, STAFF): LocationTagsUpdated(location::LocationTagsUpdated) = "com.blokmap.location.tags.updated",
	(Level::INFO, STAFF): LocationImagesReordered(location::LocationImagesReordered) = "com.blokmap.location.images.reordered",
	(Level::INFO, STAFF): LocationSearchTermCreated(location::LocationSearchTermCreated) = "com.blokmap.location.search-term.created",
	(Level::INFO, STAFF): LocationSearchTermUpdated(location::LocationSearchTermUpdated) = "com.blokmap.location.search-term.updated",
	(Level::INFO, STAFF): LocationSearchTermDeleted(location::LocationSearchTermDeleted) = "com.blokmap.location.search-term.deleted",

	(Level::INFO, STAFF): OpeningTimeCreated(opening_time::OpeningTimeCreated) = "com.blokmap.opening-time.created",
	(Level::INFO, STAFF): OpeningTimeUpdated(opening_time::OpeningTimeUpdated) = "com.blokmap.opening-time.updated",
	(Level::INFO, STAFF): OpeningTimeDeleted(opening_time::OpeningTimeDeleted) = "com.blokmap.opening-time.deleted",

	(Level::INFO, STAFF): ReservationWindowCreated(reservation_window::ReservationWindowCreated) = "com.blokmap.reservation-window.created",
	(Level::INFO, STAFF): ReservationWindowDeleted(reservation_window::ReservationWindowDeleted) = "com.blokmap.reservation-window.deleted",

	(Level::INFO, STAFF): GroundPlanCreated(ground_plan::GroundPlanCreated) = "com.blokmap.ground-plan.created",
	(Level::INFO, STAFF): GroundPlanUpdated(ground_plan::GroundPlanUpdated) = "com.blokmap.ground-plan.updated",
	(Level::INFO, STAFF): GroundPlanDeleted(ground_plan::GroundPlanDeleted) = "com.blokmap.ground-plan.deleted",

	(Level::INFO, STAFF): ZoneCreated(zone::ZoneCreated) = "com.blokmap.zone.created",
	(Level::INFO, STAFF): ZoneUpdated(zone::ZoneUpdated) = "com.blokmap.zone.updated",
	(Level::INFO, STAFF): ZoneDeleted(zone::ZoneDeleted) = "com.blokmap.zone.deleted",
	(Level::INFO, STAFF): ZoneSecretRotated(zone::ZoneSecretRotated) = "com.blokmap.zone.secret.rotated",

	(Level::INFO, STAFF): ImageUploaded(image::ImageUploaded) = "com.blokmap.image.uploaded",
	(Level::INFO, STAFF): ImageDeleted(image::ImageDeleted) = "com.blokmap.image.deleted",

	(Level::INFO, ACTIVITY): ReservationRequested(reservation::ReservationRequested) = "com.blokmap.reservation.requested",
	(Level::INFO, ACTIVITY): ReservationCreated(reservation::ReservationCreated) = "com.blokmap.reservation.created",
	(Level::INFO, ACTIVITY): ReservationRejected(reservation::ReservationRejected) = "com.blokmap.reservation.rejected",
	(Level::INFO, ACTIVITY): ReservationUpdated(reservation::ReservationUpdated) = "com.blokmap.reservation.updated",
	(Level::INFO, ACTIVITY): ReservationDeleted(reservation::ReservationDeleted) = "com.blokmap.reservation.deleted",

	(Level::INFO, ACTIVITY): PenaltyCreated(penalty::PenaltyCreated) = "com.blokmap.penalty.created",

	// Who is friends with whom, or likes what, is nobody else's business
	(Level::INFO, None): ProfileFieldsOfStudyUpdated(profile::ProfileFieldsOfStudyUpdated) = "com.blokmap.profile.fields-of-study.updated",
	(Level::INFO, None): ProfileInterestsUpdated(profile::ProfileInterestsUpdated) = "com.blokmap.profile.interests.updated",
	(Level::INFO, None): ProfileFriendRequested(profile::ProfileFriendRequested) = "com.blokmap.profile.friend.requested",
	(Level::INFO, None): ProfileFriendAccepted(profile::ProfileFriendAccepted) = "com.blokmap.profile.friend.accepted",
	(Level::INFO, None): ProfileFriendRemoved(profile::ProfileFriendRemoved) = "com.blokmap.profile.friend.removed",

	(Level::INFO, None): OutboxDayCounted(outbox::OutboxDayCounted) = "com.blokmap.outbox.day.counted",
}

#[cfg(test)]
mod tests {
	use std::collections::HashSet;

	use jiff::Timestamp;
	use serde_json::json;

	use super::*;
	use crate::{MAX_CLOCK_SKEW, parse};

	#[test]
	fn every_sample_is_read_and_written_back() {
		for (ty, sample) in BlokmapEvent::SAMPLES {
			let sample: Value = serde_json::from_str(sample)
				.unwrap_or_else(|e| panic!("the sample of {ty}: {e}"));
			assert_eq!(sample["type"], *ty);

			let cloudevent = serde_json::from_value(sample.clone()).unwrap();
			let (event, payload) = parse(cloudevent, Timestamp::MAX)
				.unwrap_or_else(|e| panic!("the sample of {ty}: {e}"));

			assert_eq!(payload.type_name(), *ty);
			assert_eq!(payload.split(), (*ty, sample["data"].clone()));

			// As the relay of its producer publishes it
			let cloudevent = event.into_cloudevent("core").unwrap();
			assert_eq!(serde_json::to_value(&cloudevent).unwrap(), sample);
		}
	}

	#[test]
	fn types_are_unique_and_named_alike() {
		let types: HashSet<&str> =
			BlokmapEvent::TYPES.iter().copied().collect();
		assert_eq!(types.len(), BlokmapEvent::TYPES.len());

		for ty in types {
			let name = ty.strip_prefix("com.blokmap.").unwrap();
			assert!(
				name.chars()
					.all(|c| c.is_ascii_lowercase() || "-.".contains(c)),
				"{ty}",
			);
		}
	}

	#[test]
	fn unit_like_payloads_are_never_null() {
		for (ty, sample) in BlokmapEvent::SAMPLES {
			let sample: Value = serde_json::from_str(sample).unwrap();
			assert!(sample["data"].is_object(), "{ty}");

			let read = BlokmapEvent::read(ty, &Value::Null);
			assert!(matches!(read, Err(EventError::InvalidData(_))), "{ty}");
		}
	}

	/// A consumer that is behind on its producer still understands it
	#[test]
	fn unknown_fields_are_ignored() {
		for (ty, sample) in BlokmapEvent::SAMPLES {
			let sample: Value = serde_json::from_str(sample).unwrap();
			let mut data = sample["data"].clone();
			data["addedLater"] = json!({ "some": "thing" });

			let (_, read) = BlokmapEvent::read(ty, &data).unwrap().split();
			assert_eq!(read, sample["data"], "{ty}");
		}
	}

	#[test]
	fn everything_about_a_location_says_which_and_whose() {
		for (ty, sample) in BlokmapEvent::SAMPLES {
			let sample: Value = serde_json::from_str(sample).unwrap();
			let is_elsewhere = [
				"cache",
				"field-of-study",
				"outbox",
				"penalty",
				"profile",
				"tag",
			]
			.contains(&sample["source"].as_str().unwrap());

			if is_elsewhere {
				continue;
			}

			assert!(sample["data"]["locationId"].is_string(), "{ty}");
			assert!(sample["data"].get("institutionId").is_some(), "{ty}");
		}
	}

	#[test]
	fn events_from_the_future_are_refused() {
		let (_, sample) = BlokmapEvent::SAMPLES[0];
		let cloudevent: cloudevents::Event =
			serde_json::from_str(sample).unwrap();
		let occurred_at =
			Event::try_from(cloudevent.clone()).unwrap().occurred_at;

		let read_at = |now| parse(cloudevent.clone(), now);

		assert!(read_at(occurred_at - MAX_CLOCK_SKEW).is_ok());
		assert!(matches!(
			read_at(occurred_at - MAX_CLOCK_SKEW * 2),
			Err(EventError::InvalidEnvelope(_)),
		));
	}
}
