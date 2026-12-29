#[macro_use]
extern crate tracing;

use std::cell::Cell;
use std::collections::HashMap;
use std::ops::Deref;
use std::sync::Arc;
use std::time::Instant;

use blokmap_auth::authorization::AuthorizationPrincipal;
use blokmap_auth::extractor::JwtSession;
use deadpool_diesel::Runtime;
use deadpool_diesel::postgres::{BuildError, Manager, Pool};
use diesel::{Connection, PgConnection};
use error_type::RecordError;
use opentelemetry::{KeyValue, global};
use opentelemetry_semantic_conventions::attribute::{
	DB_CLIENT_CONNECTION_POOL_NAME,
	DB_NAMESPACE,
	DB_SYSTEM_NAME,
	SERVER_ADDRESS,
	SERVER_PORT,
};
use otel::build_target;
use tracing::Span;
use tracing::field::Empty;
use tracing_opentelemetry::OpenTelemetrySpanExt;
use url::Url;
use uuid::Uuid;

#[macro_use]
pub mod types;

mod attributes;
mod constraint;
mod error;
mod events;
mod instrumentation;
mod metrics;
mod pagination;
mod record;

pub use attributes::*;
pub use constraint::{Constraint, ConstraintKind};
pub use error::*;
pub use events::{CollectedEvent, event_notifier};
pub use metrics::{DbErrorInfo, DbOp, db_namespace, observe, observe_rows};
pub use pagination::*;
pub use record::*;
pub use types::*;

use crate::events::EventScope;
use crate::metrics::DB_METRICS;

const TARGET: &str = build_target!("core", "database", "client");

pub type DbConn = PgConnection;

/// Helper function to extract a W3C traceparent from the current span
#[inline]
#[must_use]
pub fn current_traceparent() -> Option<String> {
	let cx = tracing::Span::current().context();
	let mut carrier: HashMap<String, String> = HashMap::new();
	global::get_text_map_propagator(|p| p.inject_context(&cx, &mut carrier));
	carrier.remove("traceparent")
}

/// The actor who brought about a database call
///
/// TODO: see if this can be reconciled with the auth adapters principal
#[derive(Clone, Copy, Debug, Default)]
pub enum Actor {
	/// A user
	User(ProfileId),
	/// An internal service
	///
	/// eg.
	/// - `reservation_worker`
	/// - `event_exporter`
	System(&'static str),
	#[default]
	Anonymous,
}

impl Actor {
	/// Convert a [`JwtSession`] into an [`Actor`]
	///
	/// Returns [`Self::Anonymous`] if it isn't a profile session
	#[inline]
	#[must_use]
	pub fn from_session<S>(value: &S) -> Self
	where
		S: Deref<Target = JwtSession>,
	{
		if value.deref().principal == AuthorizationPrincipal::Profile {
			Actor::User(ProfileId(value.sub))
		} else {
			Self::default()
		}
	}

	/// Convert a [`Option<JwtSession>`] into an [`Actor`]
	///
	/// Returns [`Self::Anonymous`] if [`None`] or if it isn't a profile session
	#[inline]
	#[must_use]
	pub fn from_session_opt<S>(value: Option<&S>) -> Self
	where
		S: Deref<Target = JwtSession>,
	{
		if let Some(session) = value
			&& session.deref().principal == AuthorizationPrincipal::Profile
		{
			Actor::User(ProfileId(session.sub))
		} else {
			Self::default()
		}
	}

	/// Split [`self`] into the columns needed for an outbox row: \
	/// `(actor_type, actor_id, actor_name)`
	#[inline]
	#[must_use]
	pub fn to_columns(
		&self,
	) -> (&'static str, Option<Uuid>, Option<&'static str>) {
		match self {
			Self::User(id) => ("user", Some(id.0), None),
			Self::System(name) => ("system", None, Some(name)),
			Self::Anonymous => ("anonymous", None, None),
		}
	}
}

/// The context needed to run a database operation
///
/// # Fields
/// 0. A database connection
/// 1. The actor performing the operation
/// 2. The current traceparent (if available)
///
/// It also carries the event that caused the current operation (see
/// [`with_parent`](Self::with_parent)) and collects the emitted events (see
/// [`collect`](Self::collect))
pub struct DbCtx<'c> {
	pub conn:        &'c mut DbConn,
	pub actor:       Actor,
	pub traceparent: Option<&'c str>,
	events:          EventScope,
}

impl<'c> DbCtx<'c> {
	/// Create a new [`DbCtx`], without a causing event
	#[inline]
	#[must_use]
	pub fn new(
		conn: &'c mut DbConn,
		actor: Actor,
		traceparent: Option<&'c str>,
	) -> Self {
		Self { conn, actor, traceparent, events: EventScope::default() }
	}

	/// The ID of the event that caused the current operation (if any)
	#[inline]
	#[must_use]
	pub const fn eventparent(&self) -> Option<EventId> { self.events.parent() }

	/// The ID of the outermost event of the current chain (if any)
	#[inline]
	#[must_use]
	pub const fn eventroot(&self) -> Option<EventId> { self.events.root() }

	/// Run the operation as caused by the event with the given ID
	///
	/// Events created in it get that event as their parent, and the outermost
	/// event of the chain as their root. The previous parent and root are
	/// restored afterwards, whatever the operation returned
	#[inline]
	pub fn caused_by<T, F>(&mut self, event_id: EventId, operation: F) -> T
	where
		F: FnOnce(&mut Self) -> T,
	{
		let previous = self.events.enter(event_id);
		let output = operation(self);
		self.events.restore(previous);

		output
	}

	/// Collect an emitted event, to be logged by [`ScopedDbClient::run`]
	///
	/// Only call this after the event was inserted into the outbox. Events
	/// collected in a transaction that rolls back are dropped
	#[inline]
	pub fn collect(&mut self, event: Box<dyn CollectedEvent>) {
		self.events.collect(event);
	}

	/// Run the operation in a transaction with a context that wraps the
	/// transaction's connection
	///
	/// The events it collects are only kept if the transaction commits
	#[inline]
	pub fn transaction<T, E, F>(&mut self, operation: F) -> Result<T, E>
	where
		F: FnOnce(&mut DbCtx<'_>) -> Result<T, E>,
		E: From<diesel::result::Error>,
	{
		let (actor, traceparent) = (self.actor, self.traceparent);
		let scope = self.events.child();

		let (output, events) = self.conn.transaction::<_, E, _>(|conn| {
			let mut txn_ctx = DbCtx { conn, actor, traceparent, events: scope };
			let output = operation(&mut txn_ctx)?;

			Ok((output, txn_ctx.events.take_events()))
		})?;

		self.events.absorb(events);

		Ok(output)
	}
}

/// Where a database lives, as parsed from its connection URL
///
/// Never contains the credentials of the URL, so it is safe to record in
/// telemetry
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DbTarget {
	pub host:     String,
	pub port:     u16,
	pub database: String,
}

impl DbTarget {
	/// The default PostgreSQL port
	const DEFAULT_PORT: u16 = 5432;

	/// Parse a PostgreSQL connection URL
	///
	/// Best effort: parts that can't be parsed are replaced by placeholders,
	/// connecting will fail with a proper error later on
	#[must_use]
	pub fn from_url(database_url: &str) -> Self {
		let Ok(url) = Url::parse(database_url) else {
			return Self {
				host:     String::from("unknown"),
				port:     Self::DEFAULT_PORT,
				database: String::from("unknown"),
			};
		};

		let host = url.host_str().unwrap_or("localhost").to_owned();
		let port = url.port().unwrap_or(Self::DEFAULT_PORT);
		let database = url.path().trim_start_matches('/');
		let database =
			if database.is_empty() { url.username() } else { database };

		Self { host, port, database: database.to_owned() }
	}

	/// A name for the connection pool to this database:
	/// `host:port/database`
	#[must_use]
	pub fn pool_name(&self) -> String {
		format!("{}:{}/{}", self.host, self.port, self.database)
	}
}

tokio::task_local! {
	/// Statements run in the current request, see [`count_queries`]
	static REQUEST_QUERY_COUNT: Cell<u32>;
}

/// Count statements towards the current request, if any, see
/// [`count_queries`]
fn add_request_queries(query_count: u32) {
	let _ = REQUEST_QUERY_COUNT.try_with(|count| {
		count.set(count.get().saturating_add(query_count));
	});
}

/// Run a future, counting the SQL statements that database operations in it
/// run
///
/// Only operations awaited by the future itself are counted, not those in
/// tasks it spawns
pub async fn count_queries<F: Future>(future: F) -> (F::Output, u32) {
	REQUEST_QUERY_COUNT
		.scope(Cell::new(0), async move {
			let output = future.await;
			let count = REQUEST_QUERY_COUNT.with(Cell::get);

			(output, count)
		})
		.await
}

/// A client to handle database calls
#[derive(Clone)]
pub struct DbClient {
	pub pool:        Pool,
	target:          Arc<DbTarget>,
	/// The `db.client.connection.pool.name` attribute
	pool_attributes: Arc<[KeyValue]>,
}

/// A database client scoped to an actor
///
/// Cheap to clone, the connection pool is reference counted
#[derive(Clone)]
pub struct ScopedDbClient {
	client: DbClient,
	actor:  Actor,
}

impl DbClient {
	/// Create a new database client
	///
	/// Also installs the diesel instrumentation for every connection created
	/// afterwards, see [`instrumentation`]
	#[instrument(
		skip_all,
		level = "info",
		target = TARGET,
		name = "db.new"
		fields(
			otel.kind = "internal",
			{DB_SYSTEM_NAME} = "postgresql",
			{DB_NAMESPACE} = Empty,
			{SERVER_ADDRESS} = Empty,
			{SERVER_PORT} = Empty,
		),
	)]
	#[inline]
	pub fn new(database_url: &str) -> Result<Self, BuildError> {
		let target = DbTarget::from_url(database_url);

		let span = Span::current();
		span.record(DB_NAMESPACE, target.database.as_str());
		span.record(SERVER_ADDRESS, target.host.as_str());
		span.record(SERVER_PORT, target.port);

		let manager = Manager::new(database_url, Runtime::Tokio1);
		let pool = Pool::builder(manager).build()?;

		Ok(Self::from_pool(pool, target))
	}

	/// Create a new database client that takes its connections from an
	/// existing pool to the target, for pools that need settings of their own
	///
	/// Also installs the diesel instrumentation for every connection created
	/// afterwards, see [`instrumentation`]
	#[must_use]
	pub fn from_pool(pool: Pool, target: DbTarget) -> Self {
		metrics::set_server_attributes(&target);
		instrumentation::install();

		let pool_attributes = Arc::new([KeyValue::new(
			DB_CLIENT_CONNECTION_POOL_NAME,
			target.pool_name(),
		)]);

		Self { pool, target: Arc::new(target), pool_attributes }
	}

	/// The database this client connects to
	#[inline]
	#[must_use]
	pub fn target(&self) -> &DbTarget { &self.target }

	/// The name of the connection pool, as used in telemetry:
	/// `host:port/database`
	#[inline]
	#[must_use]
	pub fn pool_name(&self) -> String { self.target.pool_name() }

	/// Add information about the [`Actor`] performing this operation
	#[inline]
	#[must_use]
	pub fn scoped(self, actor: Actor) -> ScopedDbClient {
		ScopedDbClient { client: self, actor }
	}
}

impl ScopedDbClient {
	/// Run the given operation
	///
	/// Records how long it waited for a connection and for a blocking thread,
	/// and how many statements it ran. Errors of the operation itself are
	/// recorded on the spans of its queries, not here
	///
	/// The events it committed are logged and the outbox relay is woken on
	/// the blocking thread, so a caller dropped in the meantime doesn't skip
	/// that
	#[instrument(
		skip_all,
		level = "info",
		target = TARGET,
		name = "db.run"
		fields(
			otel.kind = "internal",
			{DB_SYSTEM_NAME} = "postgresql",
			{DB_NAMESPACE} = self.client.target.database.as_str(),
			{DB_POOL_WAIT_TIME} = Empty,
			{DB_INTERACT_WAIT_TIME} = Empty,
			{DB_QUERY_COUNT} = Empty,
		),
	)]
	#[inline]
	pub async fn run<F, T, E>(&self, operation: F) -> DbResult<T, E>
	where
		F: for<'c> FnOnce(&mut DbCtx<'c>) -> Result<T, E> + Send + 'static,
		T: Send + 'static,
		E: Send + 'static,
	{
		let span = Span::current();
		let traceparent = current_traceparent();
		let actor = self.actor;

		let pool_start = Instant::now();
		let conn = self
			.client
			.pool
			.get()
			.await
			.map_err(Into::<DbInteractionError>::into)
			.record_err()?;
		let pool_wait = pool_start.elapsed().as_secs_f64();

		DB_METRICS
			.connection_wait_time
			.record(pool_wait, &self.client.pool_attributes);
		span.record(DB_POOL_WAIT_TIME, pool_wait);

		let queued = Instant::now();
		let inner_span = span.clone();

		let (result, interact_wait, query_count) = conn
			.interact(move |c| {
				let interact_wait = queued.elapsed().as_secs_f64();

				inner_span.in_scope(|| {
					let mut ctx = DbCtx::new(c, actor, traceparent.as_deref());

					// Start counting from zero, the thread may have run other
					// operations before
					instrumentation::take_query_count();
					let result = operation(&mut ctx);
					let query_count = instrumentation::take_query_count();

					// Whatever is left was committed, also when the operation
					// failed afterwards
					let events = ctx.events.take_events();

					if !events.is_empty() {
						events::event_notifier().notify_one();
					}

					for event in events {
						event.log();
					}

					(result, interact_wait, query_count)
				})
			})
			.await
			.map_err(Into::<DbInteractionError>::into)
			.record_err()?;

		span.record(DB_INTERACT_WAIT_TIME, interact_wait);
		span.set_attribute(DB_QUERY_COUNT, i64::from(query_count));

		add_request_queries(query_count);

		Ok(result)
	}

	/// Run the given operation, with the errors of running it and of the
	/// operation itself folded into one
	#[inline]
	pub async fn run_flat<F, T, E, X>(&self, operation: F) -> Result<T, X>
	where
		F: for<'c> FnOnce(&mut DbCtx<'c>) -> Result<T, E> + Send + 'static,
		T: Send + 'static,
		E: Send + 'static,
		X: From<DbInteractionError> + From<E>,
	{
		Ok(self.run(operation).await??)
	}

	/// Run the given operation in a transaction
	#[inline]
	pub async fn transaction<F, T, E>(&self, operation: F) -> DbResult<T, E>
	where
		F: for<'c> FnOnce(&mut DbCtx<'c>) -> Result<T, E> + Send + 'static,
		T: Send + 'static,
		E: From<diesel::result::Error> + Send + 'static,
	{
		self.run(move |ctx| ctx.transaction(|ctx| operation(ctx))).await
	}
}

#[cfg(test)]
mod tests {
	use super::DbTarget;

	#[test]
	fn targets_never_contain_credentials() {
		let target = DbTarget::from_url(
			"postgresql://blokmap:appel@localhost:4100/blokmap",
		);

		assert_eq!(
			target,
			DbTarget {
				host:     String::from("localhost"),
				port:     4100,
				database: String::from("blokmap"),
			}
		);
		assert_eq!(target.pool_name(), "localhost:4100/blokmap");
		assert!(!format!("{target:?}").contains("appel"));
	}

	#[test]
	fn missing_url_parts_get_defaults() {
		let target = DbTarget::from_url("postgres://user@db.internal");

		assert_eq!(target.port, 5432);
		// Like libpq, the database defaults to the user name
		assert_eq!(target.database, "user");

		let target = DbTarget::from_url("not a url");
		assert_eq!(target.pool_name(), "unknown:5432/unknown");
	}
}
