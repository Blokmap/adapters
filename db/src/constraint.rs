//! What a violated constraint is about, read from its name
//!
//! Every constraint is named `type__table__fields`, eg.
//! `unq__reservation__profile_id__opening_time_id`:
//!
//! - `pk__table`, without fields as a table has one primary key
//! - `fk__table__field`
//! - `unq__table__field__field`, also for unique indexes
//! - `chk__table__rule`, with the name of a rule instead of fields

use std::fmt::{self, Display};

use diesel::result::DatabaseErrorInformation;

/// What separates the parts of a constraint name
const SEPARATOR: &str = "__";

/// The type of a constraint, the prefix of its name
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConstraintKind {
	/// `pk`
	PrimaryKey,
	/// `fk`
	ForeignKey,
	/// `unq`
	Unique,
	/// `chk`
	Check,
}

impl ConstraintKind {
	fn from_prefix(prefix: &str) -> Option<Self> {
		match prefix {
			"pk" => Some(Self::PrimaryKey),
			"fk" => Some(Self::ForeignKey),
			"unq" => Some(Self::Unique),
			"chk" => Some(Self::Check),
			_ => None,
		}
	}
}

/// A violated constraint
///
/// Only its name is known if that doesn't follow the naming convention
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Constraint {
	name:   String,
	kind:   Option<ConstraintKind>,
	table:  Option<String>,
	fields: Vec<String>,
}

impl Constraint {
	/// Parse the name of a constraint
	///
	/// Never fails: a name that doesn't follow the convention gives a
	/// constraint without a kind, table and fields
	#[must_use]
	pub fn parse(name: &str) -> Self {
		Self::try_parse(name).unwrap_or_else(|| {
			Self { name: name.to_owned(), ..Self::default() }
		})
	}

	fn try_parse(name: &str) -> Option<Self> {
		let mut parts = name.split(SEPARATOR).map(ToOwned::to_owned);

		let kind = ConstraintKind::from_prefix(&parts.next()?)?;
		let table = parts.next()?;
		let fields = parts.collect::<Vec<_>>();

		// Only a primary key goes without fields
		let is_complete =
			!fields.is_empty() || kind == ConstraintKind::PrimaryKey;
		let has_empty_part =
			table.is_empty() || fields.iter().any(String::is_empty);

		if !is_complete || has_empty_part {
			return None;
		}

		Some(Self {
			name: name.to_owned(),
			kind: Some(kind),
			table: Some(table),
			fields,
		})
	}

	/// The constraint an error of the database is about
	///
	/// The database usually names the table itself, but not for an error that
	/// a trigger raised in the name of a constraint
	pub(crate) fn from_info(info: &dyn DatabaseErrorInformation) -> Self {
		let mut constraint =
			Self::parse(info.constraint_name().unwrap_or_default());

		if let Some(table) = info.table_name() {
			constraint.table = Some(table.to_owned());
		}

		constraint
	}

	/// The full name, empty if the database didn't give one
	#[inline]
	#[must_use]
	pub fn name(&self) -> &str { &self.name }

	#[inline]
	#[must_use]
	pub const fn kind(&self) -> Option<ConstraintKind> { self.kind }

	/// The table the constraint is on
	#[inline]
	#[must_use]
	pub fn table(&self) -> Option<&str> { self.table.as_deref() }

	/// The columns the constraint is on, or for a few unique constraints a
	/// name for what they compare, eg. `time`
	///
	/// Empty for primary keys and checks
	#[inline]
	#[must_use]
	pub fn fields(&self) -> &[String] {
		match self.kind {
			Some(ConstraintKind::Check) => &[],
			_ => &self.fields,
		}
	}

	/// The rule of a check constraint, eg. `seat_count_positive`
	#[must_use]
	pub fn rule(&self) -> Option<String> {
		match self.kind {
			Some(ConstraintKind::Check) => Some(self.fields.join(SEPARATOR)),
			_ => None,
		}
	}

	/// What a foreign key refers to, named after its column: `tag` for
	/// `fk__location_tag__tag_id`
	#[must_use]
	pub fn referenced(&self) -> Option<&str> {
		match (self.kind, self.fields.as_slice()) {
			(Some(ConstraintKind::ForeignKey), [field]) => {
				Some(field.strip_suffix("_id").unwrap_or(field))
			},
			_ => None,
		}
	}
}

/// The full name, for logs
impl Display for Constraint {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self.name.as_str() {
			"" => f.write_str("unknown"),
			name => f.write_str(name),
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	const NO_FIELDS: [&str; 0] = [];

	/// What the database says about an error
	struct Info {
		constraint: Option<&'static str>,
		table:      Option<&'static str>,
	}

	impl DatabaseErrorInformation for Info {
		fn message(&self) -> &'static str { "message" }

		fn details(&self) -> Option<&str> { None }

		fn hint(&self) -> Option<&str> { None }

		fn table_name(&self) -> Option<&str> { self.table }

		fn column_name(&self) -> Option<&str> { None }

		fn constraint_name(&self) -> Option<&str> { self.constraint }

		fn statement_position(&self) -> Option<i32> { None }
	}

	#[test]
	fn names_of_every_kind_are_parsed() {
		let pk = Constraint::parse("pk__location_tag");
		assert_eq!(pk.kind(), Some(ConstraintKind::PrimaryKey));
		assert_eq!(pk.table(), Some("location_tag"));
		assert_eq!(pk.fields(), NO_FIELDS);

		let fk = Constraint::parse("fk__location_tag__tag_id");
		assert_eq!(fk.kind(), Some(ConstraintKind::ForeignKey));
		assert_eq!(fk.table(), Some("location_tag"));
		assert_eq!(fk.fields(), ["tag_id"]);

		let unq =
			Constraint::parse("unq__reservation__profile_id__opening_time_id");
		assert_eq!(unq.kind(), Some(ConstraintKind::Unique));
		assert_eq!(unq.table(), Some("reservation"));
		assert_eq!(unq.fields(), ["profile_id", "opening_time_id"]);

		let chk = Constraint::parse("chk__zone__seat_count_positive");
		assert_eq!(chk.kind(), Some(ConstraintKind::Check));
		assert_eq!(chk.table(), Some("zone"));
		assert_eq!(chk.rule().as_deref(), Some("seat_count_positive"));
		assert_eq!(chk.fields(), NO_FIELDS, "a rule is not a field");
	}

	#[test]
	fn only_checks_have_a_rule() {
		assert_eq!(Constraint::parse("unq__tag__slug").rule(), None);
		assert_eq!(Constraint::parse("tag_pkey").rule(), None);
	}

	#[test]
	fn foreign_keys_refer_to_their_column() {
		let referenced =
			|name| Constraint::parse(name).referenced().map(ToOwned::to_owned);

		assert_eq!(
			referenced("fk__reservation__opening_time_id").as_deref(),
			Some("opening_time")
		);
		assert_eq!(
			referenced("fk__zone__created_by").as_deref(),
			Some("created_by")
		);
		assert_eq!(referenced("unq__location__image_id"), None);
		assert_eq!(referenced("location_tag_tag_id_fkey"), None);
	}

	#[test]
	fn other_names_are_only_kept() {
		let names = [
			"",
			"location_pkey",
			"idx__location__slug",
			"unq",
			"unq__",
			"unq__tag",
			"unq____slug",
			"unq__tag__",
			"fk__tag",
			"chk__tag",
			"pk",
			"pk__",
			"pk__tag__",
		];

		for name in names {
			let constraint = Constraint::parse(name);

			assert_eq!(constraint.name(), name);
			assert_eq!(constraint.kind(), None, "{name}");
			assert_eq!(constraint.table(), None, "{name}");
			assert_eq!(constraint.fields(), NO_FIELDS, "{name}");
			assert_eq!(constraint.rule(), None, "{name}");
			assert_eq!(constraint.referenced(), None, "{name}");
		}
	}

	#[test]
	fn the_table_of_the_database_comes_first() {
		let constraint = Constraint::from_info(&Info {
			constraint: Some("pk__profile_institution"),
			table:      Some("profile_institution_idp"),
		});

		assert_eq!(constraint.kind(), Some(ConstraintKind::PrimaryKey));
		assert_eq!(constraint.table(), Some("profile_institution_idp"));
	}

	#[test]
	fn an_error_of_a_trigger_has_the_table_of_its_name() {
		let constraint = Constraint::from_info(&Info {
			constraint: Some("unq__reservation__profile_id__time"),
			table:      None,
		});

		assert_eq!(constraint.table(), Some("reservation"));
		assert_eq!(constraint.fields(), ["profile_id", "time"]);
	}

	#[test]
	fn a_missing_name_keeps_the_table() {
		let constraint = Constraint::from_info(&Info {
			constraint: None,
			table:      Some("tag"),
		});

		assert_eq!(constraint.name(), "");
		assert_eq!(constraint.to_string(), "unknown");
		assert_eq!(constraint.kind(), None);
		assert_eq!(constraint.table(), Some("tag"));
	}
}
