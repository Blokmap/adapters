#[macro_export]
#[rustfmt::skip]
macro_rules! uuid_id {
    ($($name:ident => $param_name:literal),* $(,)?) => {$(
		#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
		#[derive(diesel::AsExpression, diesel::FromSqlRow)]
		#[derive(serde::Serialize, serde::Deserialize)]
		#[derive(utoipa::ToSchema, utoipa::IntoParams)]
		#[diesel(sql_type = diesel::sql_types::Uuid)]
		#[serde(transparent)]
		#[into_params(names($param_name), parameter_in = Path)]
		#[schema(value_type = uuid::Uuid)]
		pub struct $name(pub uuid::Uuid);

        impl diesel::serialize::ToSql<diesel::sql_types::Uuid, diesel::pg::Pg> for $name {
            fn to_sql<'b>(
				&'b self,
				out: &mut diesel::serialize::Output<'b, '_, diesel::pg::Pg>
			) -> diesel::serialize::Result {
                <uuid::Uuid as diesel::serialize::ToSql<diesel::sql_types::Uuid, diesel::pg::Pg>>::to_sql(&self.0, out)
            }
        }

        impl diesel::deserialize::FromSql<diesel::sql_types::Uuid, diesel::pg::Pg> for $name {
            fn from_sql(bytes: diesel::pg::PgValue<'_>) -> diesel::deserialize::Result<Self> {
                <uuid::Uuid as diesel::deserialize::FromSql<diesel::sql_types::Uuid, diesel::pg::Pg>>::from_sql(bytes)
					.map(Self)
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.0.fmt(f)
            }
        }
    )*};
}

#[macro_export]
#[rustfmt::skip]
macro_rules! i32_id {
    ($($name:ident => $param_name:literal),* $(,)?) => {$(
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
		#[derive(Default)]
        #[derive(diesel::AsExpression, diesel::FromSqlRow)]
		#[derive(serde::Serialize, serde::Deserialize)]
		#[derive(utoipa::ToSchema, utoipa::IntoParams)]
        #[diesel(sql_type = diesel::sql_types::Integer)]
        #[serde(transparent)]
		#[into_params(names($param_name), parameter_in = Path)]
		#[schema(value_type = i32)]
        pub struct $name(pub i32);

        impl diesel::serialize::ToSql<diesel::sql_types::Integer, diesel::pg::Pg> for $name {
            fn to_sql<'b>(
				&'b self,
				out: &mut diesel::serialize::Output<'b, '_, diesel::pg::Pg>
			) -> diesel::serialize::Result {
                <i32 as diesel::serialize::ToSql<diesel::sql_types::Integer, diesel::pg::Pg>>::to_sql(&self.0, out)
            }
        }

        impl diesel::deserialize::FromSql<diesel::sql_types::Integer, diesel::pg::Pg> for $name {
            fn from_sql(bytes: diesel::pg::PgValue<'_>) -> diesel::deserialize::Result<Self> {
                <i32 as diesel::deserialize::FromSql<diesel::sql_types::Integer, diesel::pg::Pg>>::from_sql(bytes)
					.map(Self)
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.0.fmt(f)
            }
        }
    )*};
}

uuid_id!(
	EventId => "event_id",
	ProfileId => "profile_id",
);
