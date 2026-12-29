//! Events as `CloudEvent`s, which is how they travel from their producer to
//! its consumers

use cloudevents::event::EventBuilderError;
use cloudevents::{AttributesReader, Data, EventBuilder as _, EventBuilderV10};
use db::EventId;
use error_type::ErrorType;
use jiff::{SignedDuration, Timestamp};
use serde_json::Value;
use thiserror::Error;
use uuid::Uuid;

use crate::{BlokmapEvent, Event, EventSource};

const PRODUCER: &str = "producer";
const ACTORID: &str = "actorid";
const ACTORTYPE: &str = "actortype";
const TRACEPARENT: &str = "traceparent";
const EVENTPARENT: &str = "eventparent";
const EVENTROOT: &str = "eventroot";

/// How far the clock of a producer may be ahead of that of a consumer
pub const MAX_CLOCK_SKEW: SignedDuration = SignedDuration::from_mins(5);

/// Why a consumer can't process an event
///
/// Its message can quote the event, so it doesn't belong in logs
#[derive(Debug, Error, ErrorType)]
pub enum EventError {
	/// This version of the crate has no event with this type
	#[error("unknown type `{0}`")]
	#[error_type = "unknown_type"]
	UnknownType(String),
	/// This version of the crate has no such [`EventSource`]
	#[error("unknown source `{0}`")]
	#[error_type = "unknown_source"]
	UnknownSource(String),
	/// The type is known, but the data doesn't fit it
	#[error("invalid data: {0}")]
	#[error_type = "invalid_data"]
	InvalidData(#[from] serde_json::Error),
	/// An attribute is missing, or makes no sense
	#[error("invalid envelope: {0}")]
	#[error_type = "invalid_envelope"]
	InvalidEnvelope(&'static str),
}

/// Read an event with its payload, as received at `now`
///
/// # Errors
/// Errors if this version of the crate can't make sense of it
pub fn parse(
	event: cloudevents::Event,
	now: Timestamp,
) -> Result<(Event, BlokmapEvent), EventError> {
	let event = Event::try_from(event)?;

	if event.source.parse::<EventSource>().is_err() {
		return Err(EventError::UnknownSource(event.source));
	}

	if event.occurred_at.duration_since(now) > MAX_CLOCK_SKEW {
		return Err(EventError::InvalidEnvelope("`time` is in the future"));
	}

	let payload = BlokmapEvent::read(&event.ty, &event.data)?;

	Ok((event, payload))
}

impl Event {
	/// The `CloudEvent` of an outbox row, in structured mode, as published by
	/// a producer such as `core`
	///
	/// # Errors
	/// Errors if the SDK refuses an attribute, eg. a time it can't parse. It
	/// checks little, so this is a guard against panics more than a
	/// validation.
	pub fn into_cloudevent(
		self,
		producer: &str,
	) -> Result<cloudevents::Event, EventBuilderError> {
		// augh augh augh augh augh augh augh augh augh augh augh augh
		let occurred_at = self.occurred_at.to_string();

		let mut builder = EventBuilderV10::new()
			.id(self.id.0.to_string())
			.source(self.source)
			.ty(self.ty)
			.time(occurred_at)
			.data("application/json", self.data)
			.extension(PRODUCER, producer);

		if let Some(sub) = self.subject {
			builder = builder.subject(sub);
		}

		// Users by ID, system actors by name, anonymous ones without
		let actor_id = match self.actor_type.as_str() {
			"user" => self.actor_id.map(|id| id.to_string()),
			"system" => self.actor_name,
			_ => None,
		};

		builder = builder.extension(ACTORTYPE, self.actor_type);

		if let Some(actor_id) = actor_id {
			builder = builder.extension(ACTORID, actor_id);
		}

		if let Some(traceparent) = self.traceparent {
			builder = builder.extension(TRACEPARENT, traceparent);
		}

		if let Some(eventparent) = self.eventparent {
			builder = builder.extension(EVENTPARENT, eventparent.0.to_string());
		}

		if let Some(eventroot) = self.eventroot {
			builder = builder.extension(EVENTROOT, eventroot.0.to_string());
		}

		builder.build()
	}
}

impl TryFrom<cloudevents::Event> for Event {
	type Error = EventError;

	fn try_from(value: cloudevents::Event) -> Result<Self, Self::Error> {
		let ext = |name| value.extension(name).map(ToString::to_string);

		let id = value
			.id()
			.parse()
			.map_err(|_| EventError::InvalidEnvelope("`id` is not a UUID"))?;

		let occurred_at = value
			.time()
			.and_then(|time| {
				let nanos = time.timestamp_subsec_nanos().try_into().ok()?;

				Timestamp::new(time.timestamp(), nanos).ok()
			})
			.ok_or(EventError::InvalidEnvelope("`time` is missing"))?;

		let actor_type = ext(ACTORTYPE)
			.ok_or(EventError::InvalidEnvelope("`actortype` is missing"))?;
		let (actor_id, actor_name) = read_actor(&actor_type, ext(ACTORID))?;

		let data = match value.data() {
			Some(Data::Json(data)) => data.clone(),
			Some(Data::String(_) | Data::Binary(_)) => {
				return Err(EventError::InvalidEnvelope("`data` is not JSON"));
			},
			None => Value::Null,
		};

		Ok(Event {
			id: EventId(id),
			source: value.source().clone(),
			ty: value.ty().to_owned(),
			subject: value.subject().map(str::to_owned),
			actor_type,
			actor_id,
			actor_name,
			occurred_at,
			traceparent: ext(TRACEPARENT),
			eventparent: read_event_id(
				ext(EVENTPARENT),
				"`eventparent` is not a UUID",
			)?,
			eventroot: read_event_id(
				ext(EVENTROOT),
				"`eventroot` is not a UUID",
			)?,
			data,
		})
	}
}

/// Read the `(actor_id, actor_name)` of a type of actor, of which only the
/// one that fits it can be there
fn read_actor(
	actor_type: &str,
	actor_id: Option<String>,
) -> Result<(Option<Uuid>, Option<String>), EventError> {
	match (actor_type, actor_id) {
		("user", Some(id)) => {
			let id = id.parse().map_err(|_| {
				EventError::InvalidEnvelope("`actorid` is not a UUID")
			})?;

			Ok((Some(id), None))
		},
		("system", Some(name)) => Ok((None, Some(name))),
		("anonymous", None) => Ok((None, None)),
		("user" | "system" | "anonymous", _) => {
			Err(EventError::InvalidEnvelope(
				"`actorid` doesn't fit the `actortype`",
			))
		},
		_ => Err(EventError::InvalidEnvelope("`actortype` is unknown")),
	}
}

fn read_event_id(
	id: Option<String>,
	error: &'static str,
) -> Result<Option<EventId>, EventError> {
	id.map(|id| id.parse().map(EventId))
		.transpose()
		.map_err(|_| EventError::InvalidEnvelope(error))
}

#[cfg(test)]
mod tests {
	use serde_json::json;

	use super::*;

	fn event(actor_type: &str) -> Event {
		Event {
			id:          EventId(Uuid::now_v7()),
			source:      String::from("reservation"),
			ty:          String::from("com.blokmap.reservation.deleted"),
			subject:     Some(Uuid::now_v7().to_string()),
			actor_type:  actor_type.to_owned(),
			actor_id:    None,
			actor_name:  None,
			occurred_at: "2027-01-15T08:00:00.5Z".parse().unwrap(),
			traceparent: Some(String::from(
				"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
			)),
			eventparent: Some(EventId(Uuid::now_v7())),
			eventroot:   Some(EventId(Uuid::now_v7())),
			data:        json!({ "state": "Created" }),
		}
	}

	/// The structured `CloudEvent` of an event, and the event it reads back as
	fn round_trip(event: Event) -> (Value, Event) {
		let cloudevent = event.into_cloudevent("core").unwrap();
		let json = serde_json::to_value(&cloudevent).unwrap();

		(json, Event::try_from(cloudevent).unwrap())
	}

	fn assert_same(read_back: &Event, event: &Event) {
		assert_eq!(read_back.id, event.id);
		assert_eq!(read_back.source, event.source);
		assert_eq!(read_back.ty, event.ty);
		assert_eq!(read_back.subject, event.subject);
		assert_eq!(read_back.actor_type, event.actor_type);
		assert_eq!(read_back.actor_id, event.actor_id);
		assert_eq!(read_back.actor_name, event.actor_name);
		assert_eq!(read_back.occurred_at, event.occurred_at);
		assert_eq!(read_back.traceparent, event.traceparent);
		assert_eq!(read_back.eventparent, event.eventparent);
		assert_eq!(read_back.eventroot, event.eventroot);
		assert_eq!(read_back.data, event.data);
	}

	#[test]
	fn users_are_named_by_id() {
		let user_id = Uuid::now_v7();
		let event = Event { actor_id: Some(user_id), ..event("user") };

		let (json, read_back) = round_trip(event.clone());

		assert_eq!(json["specversion"], "1.0");
		assert_eq!(json["id"], event.id.to_string());
		assert_eq!(json["type"], "com.blokmap.reservation.deleted");
		assert_eq!(json["time"], "2027-01-15T08:00:00.500Z");
		assert_eq!(json["producer"], "core");
		assert_eq!(json["actortype"], "user");
		assert_eq!(json["actorid"], user_id.to_string());
		assert_eq!(json["eventparent"], event.eventparent.unwrap().to_string());
		assert_eq!(json["eventroot"], event.eventroot.unwrap().to_string());
		assert_eq!(json["data"], json!({ "state": "Created" }));

		assert_same(&read_back, &event);
	}

	#[test]
	fn system_actors_are_named_by_name() {
		let event = Event {
			actor_name: Some(String::from("reservation_worker")),
			..event("system")
		};

		let (json, read_back) = round_trip(event.clone());

		assert_eq!(json["actortype"], "system");
		assert_eq!(json["actorid"], "reservation_worker");

		assert_same(&read_back, &event);
	}

	#[test]
	fn anonymous_actors_have_no_id() {
		let event = Event { traceparent: None, ..event("anonymous") };

		let (json, read_back) = round_trip(event.clone());

		assert_eq!(json["actortype"], "anonymous");
		assert!(json.get("actorid").is_none());
		assert!(json.get("traceparent").is_none());

		assert_same(&read_back, &event);
	}

	/// The `error.type` of reading the first sample with some attributes
	/// changed, or removed if `null`
	fn error_of(changes: &Value) -> &'static str {
		let (_, sample) = BlokmapEvent::SAMPLES[0];
		let mut sample: Value = serde_json::from_str(sample).unwrap();

		for (name, value) in changes.as_object().unwrap() {
			if value.is_null() {
				sample.as_object_mut().unwrap().remove(name);
			} else {
				sample[name] = value.clone();
			}
		}

		let event = serde_json::from_value(sample).unwrap();

		parse(event, Timestamp::MAX).unwrap_err().error_type()
	}

	#[test]
	fn every_reason_not_to_process_an_event() {
		let cases = [
			(json!({ "type": "com.blokmap.zone.painted" }), "unknown_type"),
			(json!({ "source": "building" }), "unknown_source"),
			(json!({ "data": { "nme": "tags" } }), "invalid_data"),
			(json!({ "data": null }), "invalid_data"),
			(json!({ "id": "42" }), "invalid_envelope"),
			(json!({ "time": null }), "invalid_envelope"),
			(json!({ "actortype": null }), "invalid_envelope"),
			(json!({ "actortype": "robot" }), "invalid_envelope"),
			(json!({ "actortype": "anonymous" }), "invalid_envelope"),
			(json!({ "actorid": null }), "invalid_envelope"),
			(json!({ "actorid": "Ada" }), "invalid_envelope"),
			(json!({ "eventparent": "42" }), "invalid_envelope"),
			(json!({ "eventroot": "42" }), "invalid_envelope"),
			(
				json!({ "datacontenttype": "text/plain", "data": "hi" }),
				"invalid_envelope",
			),
		];

		for (changes, error_type) in cases {
			assert_eq!(error_of(&changes), error_type, "{changes}");
		}
	}
}
