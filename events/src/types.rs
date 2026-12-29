//! The IDs in payloads and subjects

use db::{i32_id, uuid_id};

uuid_id!(
	ImageId => "image_id",
	InstitutionId => "institution_id",
	LocationId => "location_id",
	OpeningTimeSequenceId => "opening_time_sequence_id",
	PenaltyId => "penalty_id",
	ReservationId => "reservation_id",
);

i32_id!(
	FieldOfStudyId => "field_of_study_id",
	GroundPlanId => "ground_plan_id",
	InterestId => "interest_id",
	OpeningTimeId => "opening_time_id",
	ReservationWindowId => "reservation_window_id",
	TagId => "tag_id",
	ZoneId => "zone_id",
);
