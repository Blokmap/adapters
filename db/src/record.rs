use std::fmt::Debug;

use diesel::dsl::{AsSelect, EqAny, Returning, SqlTypeOf, Values};
use diesel::expression::is_aggregate::No;
use diesel::expression::{AsExpression, ValidGrouping};
use diesel::pg::Pg;
use diesel::prelude::*;
use diesel::query_builder::{
	AsQuery,
	DeleteStatement,
	IntoUpdateTarget,
	Query,
	QueryFragment,
	QueryId,
	UpdateStatement,
};
use diesel::query_dsl::methods::{FilterDsl, FindDsl, LoadQuery, SelectDsl};
use diesel::sql_types::{HasSqlType, SqlType};
use diesel::{QueryDsl, Queryable, SelectableExpression};
use opentelemetry_semantic_conventions::trace::{
	DB_COLLECTION_NAME,
	DB_NAMESPACE,
	DB_OPERATION_BATCH_SIZE,
	DB_OPERATION_NAME,
	DB_QUERY_SUMMARY,
	DB_SYSTEM_NAME,
};
use otel::build_target;
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use super::{DbConn, DbOp, DbQueryResult, db_namespace, observe, observe_rows};

const TARGET: &str = build_target!("core", "database");

type PkOf<T> = <T as Table>::PrimaryKey;
type InsertPk<T, V> =
	Returning<Values<diesel::dsl::insert_into<T>, V>, PkOf<T>>;
/// The update of the row of record `R`, to the values of `R`
type UpdateOf<'s, T, R> = UpdateStatement<
	T,
	<&'s R as IntoUpdateTarget>::WhereClause,
	<&'s R as AsChangeset>::Changeset,
>;

pub trait HasTableExt {
	type Table: Table;

	const TABLE_NAME: &'static str;

	fn table() -> Self::Table;
}

impl<T: HasTableExt> HasTableExt for &T {
	type Table = T::Table;

	const TABLE_NAME: &'static str = T::TABLE_NAME;

	#[inline]
	fn table() -> Self::Table { T::table() }
}

#[rustfmt::skip]
pub trait DbRecord<T>
where
	Self: Sized + HasTableExt<Table = T> + Selectable<Pg>,
	T: Table,
{
	#[instrument(
		skip_all,
		level = "debug"
		target = TARGET,
		fields(
			otel.name = %format_args!("SELECT {}", Self::TABLE_NAME),
			otel.kind = "client",
			{DB_SYSTEM_NAME} = "postgresql",
			{DB_COLLECTION_NAME} = Self::TABLE_NAME,
			{DB_NAMESPACE} = db_namespace(),
			{DB_OPERATION_NAME} = "SELECT",
			{DB_QUERY_SUMMARY} = %format_args!("SELECT {}", Self::TABLE_NAME),
		),
	)]
	#[inline]
	fn select<I, C, R>(
		q_id: I,
		column: C,
		conn: &mut DbConn,
	) -> Result<R, diesel::result::Error>
	where
		T: FindDsl<I>,
		<T as FindDsl<I>>::Output: SelectDsl<C>,
		for<'q> <<T as FindDsl<I>>::Output as SelectDsl<C>>::Output: LoadQuery<'q, DbConn, R>,
		C: SelectableExpression<Self::Table>
			+ ValidGrouping<(), IsAggregate = No>
			+ QueryFragment<Pg>
			+ QueryId
			+ Debug,
		Pg: HasSqlType<C::SqlType>,
		R: Queryable<C::SqlType, Pg> + 'static,
	{
		observe(DbOp::select(Self::TABLE_NAME), || {
			QueryDsl::find(Self::table(), q_id).select(column).get_result(conn)
		})
	}

	#[instrument(
		skip_all,
		level = "debug"
		target = TARGET,
		fields(
			otel.name = %format_args!("SELECT {}", Self::TABLE_NAME),
			otel.kind = "client",
			{DB_SYSTEM_NAME} = "postgresql",
			{DB_COLLECTION_NAME} = Self::TABLE_NAME,
			{DB_NAMESPACE} = db_namespace(),
			{DB_OPERATION_NAME} = "SELECT",
			{DB_QUERY_SUMMARY} = %format_args!("SELECT {}", Self::TABLE_NAME),
		),
	)]
	#[inline]
	fn get<I>(
		q_id: I,
		conn: &mut DbConn,
	) -> Result<Self, diesel::result::Error>
	where
		T: FindDsl<I>,
		<T as FindDsl<I>>::Output: SelectDsl<<Self as Selectable<Pg>>::SelectExpression>,
		for<'q> <<T as FindDsl<I>>::Output as SelectDsl<<Self as Selectable<Pg>>::SelectExpression>>::Output: LoadQuery<'q, DbConn, Self>,
	{
		observe(DbOp::select(Self::TABLE_NAME), || {
			QueryDsl::find(Self::table(), q_id)
				.select(<Self as Selectable<Pg>>::construct_selection())
				.get_result(conn)
		})
	}

	#[instrument(
		skip_all,
		level = "debug"
		target = TARGET,
		fields(
			otel.name = %format_args!("DELETE {}", Self::TABLE_NAME),
			otel.kind = "client",
			{DB_SYSTEM_NAME} = "postgresql",
			{DB_COLLECTION_NAME} = Self::TABLE_NAME,
			{DB_NAMESPACE} = db_namespace(),
			{DB_OPERATION_NAME} = "DELETE",
			{DB_QUERY_SUMMARY} = %format_args!("DELETE {}", Self::TABLE_NAME),
		),
	)]
	#[inline]
	fn delete<I, F>(id: I, conn: &mut PgConnection) -> QueryResult<Self>
	where
		T: FindDsl<I, Output = F>,
		F: IntoUpdateTarget,
		Returning<DeleteStatement<F::Table, F::WhereClause>, AsSelect<Self, Pg>>:
			Query + for<'q> LoadQuery<'q, PgConnection, Self>,
	{
		observe(DbOp::delete(Self::TABLE_NAME), || {
			let table = Self::table();
			let target = <T as FindDsl<I>>::find(table, id);

			diesel::delete(target)
				.returning(Self::as_returning())
				.get_result(conn)
		})
	}
}

#[rustfmt::skip]
pub trait SimplePkDbRecord<T: Table>: DbRecord<T> {
    /// `SELECT <column> FROM <table> WHERE <pk> = ANY($1)`
	#[instrument(
		skip_all,
		level = "debug"
		target = TARGET,
		fields(
			otel.name = %format_args!("SELECT {}", Self::TABLE_NAME),
			otel.kind = "client",
			{DB_SYSTEM_NAME} = "postgresql",
			{DB_COLLECTION_NAME} = Self::TABLE_NAME,
			{DB_NAMESPACE} = db_namespace(),
			{DB_OPERATION_NAME} = "SELECT",
			{DB_OPERATION_BATCH_SIZE} = q_ids.len(),
			{DB_QUERY_SUMMARY} = %format_args!("SELECT {}", Self::TABLE_NAME),
		),
	)]
	#[inline]
    fn select_many<'a, I, C, R, F>(
        q_ids: &'a [I],
        column: C,
        conn: &mut DbConn,
    ) -> Result<Vec<R>, diesel::result::Error>
    where
        PkOf<T>: ExpressionMethods,
        SqlTypeOf<PkOf<T>>: SqlType,
        &'a I: AsExpression<SqlTypeOf<PkOf<T>>>,
        T: FilterDsl<EqAny<PkOf<T>, &'a [I]>, Output = F>,
        F: SelectDsl<C>,
        <F as SelectDsl<C>>::Output: LoadQuery<'a, DbConn, R>,
        C: SelectableExpression<Self::Table>
            + ValidGrouping<(), IsAggregate = No>
            + QueryFragment<Pg>
            + QueryId
            + Debug,
        Pg: HasSqlType<C::SqlType>,
        R: Queryable<C::SqlType, Pg> + 'static,
    {
        observe_rows(DbOp::select(Self::TABLE_NAME), || {
            let table = Self::table();
            let predicate = table.primary_key().eq_any(q_ids);
            let filtered = <T as FilterDsl<_>>::filter(table, predicate);
            <F as SelectDsl<C>>::select(filtered, column).load(conn)
        })
    }

	#[instrument(
		skip_all,
		level = "debug"
		target = TARGET,
		fields(
			otel.name = %format_args!("SELECT {}", Self::TABLE_NAME),
			otel.kind = "client",
			{DB_SYSTEM_NAME} = "postgresql",
			{DB_COLLECTION_NAME} = Self::TABLE_NAME,
			{DB_NAMESPACE} = db_namespace(),
			{DB_OPERATION_NAME} = "SELECT",
			{DB_OPERATION_BATCH_SIZE} = q_ids.len(),
			{DB_QUERY_SUMMARY} = %format_args!("SELECT {}", Self::TABLE_NAME),
		),
	)]
	#[inline]
	fn get_many<'q, I, F, S>(
		q_ids: &'q [I],
		conn: &mut DbConn,
	) -> Result<Vec<Self>, diesel::result::Error>
	where
        Self::SelectExpression: QueryId,
        PkOf<T>: ExpressionMethods,
        SqlTypeOf<PkOf<T>>: SqlType,
        &'q I: AsExpression<SqlTypeOf<PkOf<T>>>,
        T: FilterDsl<EqAny<PkOf<T>, &'q [I]>, Output = F>,
        F: SelectDsl<AsSelect<Self, Pg>, Output = S>,
        S: LoadQuery<'q, PgConnection, Self>,
	{
		observe_rows(DbOp::select(Self::TABLE_NAME), || {
			let table = Self::table();
			let pk = table.primary_key();

			FilterDsl::filter(table, pk.eq_any(q_ids))
				.select(Self::as_select())
				.get_results(conn)
		})
	}

	#[instrument(
		skip_all,
		level = "debug"
		target = TARGET,
		fields(
			otel.name = %format_args!("SELECT {}", Self::TABLE_NAME),
			otel.kind = "client",
			{DB_SYSTEM_NAME} = "postgresql",
			{DB_COLLECTION_NAME} = Self::TABLE_NAME,
			{DB_NAMESPACE} = db_namespace(),
			{DB_OPERATION_NAME} = "SELECT",
			{DB_OPERATION_BATCH_SIZE} = q_ids.len(),
			{DB_QUERY_SUMMARY} = %format_args!("SELECT {}", Self::TABLE_NAME),
		),
	)]
	#[inline]
	fn get_many_mapped<'q, I, F, S>(
		q_ids: &'q [I],
		conn: &mut DbConn,
	) -> DbQueryResult<Vec<(I, Self)>>
	where
        Self::SelectExpression: QueryId,
        PkOf<T>: ExpressionMethods,
        SqlTypeOf<PkOf<T>>: SqlType,
        &'q I: AsExpression<SqlTypeOf<PkOf<T>>>,
        T: FilterDsl<EqAny<PkOf<T>, &'q [I]>, Output = F>,
        F: SelectDsl<(PkOf<T>, AsSelect<Self, Pg>), Output = S>,
        S: LoadQuery<'q, PgConnection, (I, Self)>,
	{
		observe_rows(DbOp::select(Self::TABLE_NAME), || {
			let table = Self::table();
			let pk = table.primary_key();

			FilterDsl::filter(table, pk.eq_any(q_ids))
				.select((
					Self::table().primary_key(),
					Self::as_select()
				))
				.get_results(conn)
				.map_err(Into::into)
		})
	}

	#[instrument(
		skip_all,
		level = "debug"
		target = TARGET,
		fields(
			otel.name = %format_args!("DELETE {}", Self::TABLE_NAME),
			otel.kind = "client",
			{DB_SYSTEM_NAME} = "postgresql",
			{DB_COLLECTION_NAME} = Self::TABLE_NAME,
			{DB_NAMESPACE} = db_namespace(),
			{DB_OPERATION_NAME} = "DELETE",
			{DB_OPERATION_BATCH_SIZE} = q_ids.len(),
			{DB_QUERY_SUMMARY} = %format_args!("DELETE {}", Self::TABLE_NAME),
		),
	)]
	#[inline]
	fn delete_many<'q, I, F>(q_ids: &'q [I], conn: &mut PgConnection) -> QueryResult<Vec<Self>>
	where
		PkOf<T>: ExpressionMethods,
		SqlTypeOf<PkOf<T>>: SqlType,
		&'q I: AsExpression<SqlTypeOf<PkOf<T>>>,
		T: FilterDsl<EqAny<PkOf<T>, &'q [I]>, Output = F>,
		F: IntoUpdateTarget,
		Returning<DeleteStatement<F::Table, F::WhereClause>, AsSelect<Self, Pg>>:
			Query + LoadQuery<'q, PgConnection, Self>,
	{
		observe(DbOp::delete(Self::TABLE_NAME), || {
			let table = Self::table();
			let predicate = table.primary_key().eq_any(q_ids);
			let target = <T as FilterDsl<_>>::filter(table, predicate);

			diesel::delete(target)
				.returning(Self::as_select())
				.get_results(conn)
		})
	}
}

pub trait InsertableRecord<T>
where
	Self: Sized + HasTableExt<Table = T> + Insertable<T>,
	T: Table,
{
	#[instrument(
		skip_all,
		level = "debug"
		target = TARGET,
		fields(
			otel.name = %format_args!("INSERT {}", Self::TABLE_NAME),
			otel.kind = "client",
			{DB_SYSTEM_NAME} = "postgresql",
			{DB_COLLECTION_NAME} = Self::TABLE_NAME,
			{DB_NAMESPACE} = db_namespace(),
			{DB_OPERATION_NAME} = "INSERT",
			{DB_QUERY_SUMMARY} = %format_args!("INSERT {}", Self::TABLE_NAME),
		),
	)]
	#[inline]
	fn insert<'q, I>(self, conn: &mut PgConnection) -> QueryResult<I>
	where
		InsertPk<T, Self>: Query,
		InsertPk<T, Self>: LoadQuery<'q, PgConnection, I>,
	{
		observe(DbOp::insert(Self::TABLE_NAME), || {
			let table = Self::table();
			let pk = table.primary_key();

			diesel::insert_into(table)
				.values(self)
				.returning(pk)
				.get_result(conn)
		})
	}

	#[instrument(
		skip_all,
		level = "debug"
		target = TARGET,
		fields(
			otel.name = %format_args!("INSERT {}", Self::TABLE_NAME),
			otel.kind = "client",
			{DB_SYSTEM_NAME} = "postgresql",
			{DB_COLLECTION_NAME} = Self::TABLE_NAME,
			{DB_NAMESPACE} = db_namespace(),
			{DB_OPERATION_NAME} = "INSERT",
			{DB_OPERATION_BATCH_SIZE} = values.len(),
			{DB_QUERY_SUMMARY} = %format_args!("INSERT {}", Self::TABLE_NAME),
		),
	)]
	#[inline]
	fn batch_insert<'q, V, I>(
		values: &'q [V],
		conn: &mut PgConnection,
	) -> QueryResult<Vec<I>>
	where
		V: Insertable<T> + 'q,
		&'q [V]: Insertable<T>,
		InsertPk<T, &'q [V]>: Query,
		InsertPk<T, &'q [V]>: LoadQuery<'q, PgConnection, I>,
	{
		if values.is_empty() {
			return Ok(vec![]);
		}

		observe_rows(DbOp::insert(Self::TABLE_NAME), || {
			let table = Self::table();
			let pk = table.primary_key();

			diesel::insert_into(table)
				.values(values)
				.returning(pk)
				.get_results(conn)
		})
	}
}

impl<T, X> InsertableRecord<T> for &X
where
	for<'a> &'a X: Insertable<T>,
	X: HasTableExt<Table = T>,
	T: Table,
{
}

pub trait RecordUpdate<T>
where
	Self: Sized + HasTableExt<Table = T>,
	T: Table,
{
	/// Update the row with the ID of `self` to its values; `NotFound` if it
	/// doesn't exist.
	#[instrument(
		skip_all,
		level = "debug"
		target = TARGET,
		fields(
			otel.name = %format_args!("UPDATE {}", Self::TABLE_NAME),
			otel.kind = "client",
			{DB_SYSTEM_NAME} = "postgresql",
			{DB_COLLECTION_NAME} = Self::TABLE_NAME,
			{DB_NAMESPACE} = db_namespace(),
			{DB_OPERATION_NAME} = "UPDATE",
			{DB_QUERY_SUMMARY} = %format_args!("UPDATE {}", Self::TABLE_NAME),
		),
	)]
	fn update<'s, 'q, Id>(&'s self, conn: &mut PgConnection) -> QueryResult<Id>
	where
		&'s Self: IntoUpdateTarget<Table = T> + AsChangeset<Target = T>,
		UpdateOf<'s, T, Self>: AsQuery,
		Returning<UpdateOf<'s, T, Self>, PkOf<T>>:
			Query + LoadQuery<'q, PgConnection, Id>,
	{
		observe(DbOp::update(Self::TABLE_NAME), || {
			// The record is its own target: `WHERE <pk> = <its ID>`
			diesel::update(self)
				.set(self)
				.returning(Self::table().primary_key())
				.get_result(conn)
		})
	}
}

/// `.update(conn)` on an owned collection of update structs.
pub trait RecordUpdateMany<T>
where
	Self: IntoIterator<Item = Self::Record> + Sized,
	T: Table,
{
	type Record: RecordUpdate<T>;

	/// Update every row, consuming the records, atomically; `NotFound` (and
	/// nothing changed) if any of them doesn't exist.
	#[instrument(
		skip_all,
		level = "debug"
		target = TARGET,
		fields(
			otel.name = %format_args!("UPDATE {}", <Self::Record as HasTableExt>::TABLE_NAME),
			otel.kind = "client",
			{DB_SYSTEM_NAME} = "postgresql",
			{DB_COLLECTION_NAME} = <Self::Record as HasTableExt>::TABLE_NAME,
			{DB_NAMESPACE} = db_namespace(),
			{DB_OPERATION_NAME} = "UPDATE",
			{DB_QUERY_SUMMARY} = %format_args!("UPDATE {}", <Self::Record as HasTableExt>::TABLE_NAME),
		),
	)]
	fn update<'q, Id>(self, conn: &mut PgConnection) -> QueryResult<Vec<Id>>
	where
		for<'s> &'s Self::Record:
			IntoUpdateTarget<Table = T> + AsChangeset<Target = T>,
		for<'s> UpdateOf<'s, T, Self::Record>: AsQuery,
		for<'s> Returning<UpdateOf<'s, T, Self::Record>, PkOf<T>>:
			Query + LoadQuery<'q, PgConnection, Id>,
	{
		let span = Span::current();

		let records = self.into_iter();
		let mut ids = Vec::with_capacity(records.size_hint().0);

		conn.transaction(|conn| {
			for r in records {
				ids.push(r.update(conn)?);
			}

			#[allow(clippy::cast_possible_wrap)]
			let len = ids.len() as i64;
			span.set_attribute(DB_OPERATION_BATCH_SIZE, len);

			Ok(ids)
		})
	}
}

impl<T: Table, R: RecordUpdate<T>> RecordUpdateMany<T> for Vec<R> {
	type Record = R;
}

impl<T: Table, R: RecordUpdate<T>, const N: usize> RecordUpdateMany<T>
	for [R; N]
{
	type Record = R;
}
