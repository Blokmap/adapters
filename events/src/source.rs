//! What kind of entity an event is about

use std::fmt::{self, Display};
use std::str::FromStr;

/// Defines the sources, with their name on the wire
macro_rules! sources {
	($( $variant:ident = $name:literal ),* $(,)?) => {
		/// The kind of entity an event is about, its subject is the ID of one
		#[derive(Clone, Copy, Debug, PartialEq, Eq)]
		pub enum EventSource {
			$( $variant, )*
		}

		impl EventSource {
			/// The name of every source
			pub const NAMES: &[&str] = &[ $( $name ),* ];

			#[inline]
			#[must_use]
			pub const fn name(self) -> &'static str {
				match self { $( Self::$variant => $name, )* }
			}
		}

		impl FromStr for EventSource {
			type Err = UnknownSource;

			#[inline]
			fn from_str(name: &str) -> Result<Self, Self::Err> {
				match name {
					$( $name => Ok(Self::$variant), )*
					_ => Err(UnknownSource),
				}
			}
		}
	};
}

sources! {
	Cache = "cache",
	FieldOfStudy = "field-of-study",
	GroundPlan = "ground-plan",
	Image = "image",
	Interest = "interest",
	Location = "location",
	OpeningTime = "opening-time",
	OpeningTimeStats = "opening-time-stats",
	Outbox = "outbox",
	Penalty = "penalty",
	Profile = "profile",
	Reservation = "reservation",
	ReservationWindow = "reservation-window",
	Tag = "tag",
	Translation = "translation",
	VisitingSponsor = "visiting-sponsor",
	Zone = "zone",
}

impl Display for EventSource {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str(self.name())
	}
}

/// There is no [`EventSource`] with this name
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnknownSource;

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn sources_are_read_back_by_name() {
		for name in EventSource::NAMES {
			let source: EventSource = name.parse().unwrap();

			assert_eq!(source.to_string(), *name);
		}

		assert_eq!("reservations".parse::<EventSource>(), Err(UnknownSource));
	}
}
