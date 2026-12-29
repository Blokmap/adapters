//! What the database and broker tests share: an outbox with some events

#![allow(dead_code)]

use db::{Actor, DbClient, DbConn, DbCtx, DbTarget};
use deadpool_diesel::Runtime;
use deadpool_diesel::postgres::{Hook, HookError, Manager, Pool};
use diesel::connection::SimpleConnection;
use diesel::prelude::*;
use events::publisher::{Claimed, EventPublisher, LEASE, claim};
use events::schema::{OUTBOX_SQL, event_outbox};
use events::{Event, EventId};
use jiff::Timestamp;
use serde_json::json;
use uuid::Uuid;

/// The type of the events: a real one, as committed events are logged by type
pub const EVENT_TYPE: &str = "com.blokmap.tag.created";

/// The bookkeeping columns of an outbox row
#[derive(Debug, Queryable)]
pub struct Row {
	pub attempts:        i32,
	pub last_error:      Option<String>,
	pub next_attempt_at: Option<Timestamp>,
	pub published_at:    Option<Timestamp>,
	pub failed_at:       Option<Timestamp>,
}

/// An outbox that a test has to itself: in a schema of its own, on the server
/// in `DATABASE_URL`, that is gone when the test is done
pub struct World {
	pub db: DbClient,
	schema: String,
}

/// Now, as precise as Postgres keeps it
pub fn now() -> Timestamp {
	Timestamp::now().round(jiff::Unit::Microsecond).unwrap()
}

/// The moment `seconds` into 2000
pub fn in_2000(seconds: i64) -> Timestamp {
	Timestamp::from_second(946_684_800 + seconds).unwrap()
}

fn database_url() -> String {
	std::env::var("DATABASE_URL").expect("DATABASE_URL is not set")
}

impl World {
	pub fn new() -> Self {
		let url = database_url();
		let schema = format!("test_outbox_{}", Uuid::now_v7().simple());
		let use_schema = format!("SET search_path TO {schema}");

		let mut conn = DbConn::establish(&url).unwrap();
		conn.batch_execute(&format!("CREATE SCHEMA {schema}; {use_schema}"))
			.unwrap();
		conn.batch_execute(OUTBOX_SQL).unwrap();

		let manager = Manager::new(&url, Runtime::Tokio1);
		let pool = Pool::builder(manager)
			.max_size(4)
			.post_create(Hook::async_fn(move |conn, _| {
				let use_schema = use_schema.clone();

				Box::pin(async move {
					conn.interact(move |conn| conn.batch_execute(&use_schema))
						.await
						.map_err(|e| HookError::message(e.to_string()))?
						.map_err(|e| HookError::message(e.to_string()))
				})
			}))
			.build()
			.unwrap();

		let db = DbClient::from_pool(pool, DbTarget::from_url(&url));

		Self { db, schema }
	}

	/// Run anything on the database
	pub async fn run<T: Send + 'static>(
		&self,
		f: impl for<'c> FnOnce(&mut DbCtx<'c>) -> T + Send + 'static,
	) -> T {
		self.db
			.clone()
			.scoped(Actor::System("test"))
			.run(move |ctx| Ok::<_, ()>(f(ctx)))
			.await
			.unwrap()
			.unwrap()
	}

	pub async fn sql<T: Send + 'static>(
		&self,
		f: impl FnOnce(&mut DbConn) -> T + Send + 'static,
	) -> T {
		self.run(move |ctx| f(ctx.conn)).await
	}

	pub fn event(occurred_at: Timestamp) -> Event {
		Event {
			id: EventId(Uuid::now_v7()),
			source: String::from("test"),
			ty: EVENT_TYPE.to_owned(),
			subject: None,
			actor_type: String::from("system"),
			actor_id: None,
			actor_name: Some(String::from("database_tests")),
			occurred_at,
			traceparent: None,
			eventparent: None,
			eventroot: None,
			data: json!({ "test": true }),
		}
	}

	/// Insert events that occurred a second apart early in 2000, oldest
	/// first
	pub async fn insert(&self, count: i64) -> Vec<EventId> {
		let events: Vec<Event> =
			(0..count).map(|second| Self::event(in_2000(second))).collect();

		self.sql(move |conn| {
			events
				.into_iter()
				.map(|event| {
					diesel::insert_into(event_outbox::table)
						.values(&event)
						.execute(conn)
						.unwrap();

					event.id
				})
				.collect()
		})
		.await
	}

	pub async fn set_published_at(&self, id: EventId, published_at: Timestamp) {
		self.sql(move |conn| {
			diesel::update(event_outbox::table.find(id))
				.set(event_outbox::published_at.eq(published_at))
				.execute(conn)
				.unwrap();
		})
		.await;
	}

	pub async fn row(&self, id: EventId) -> Option<Row> {
		self.sql(move |conn| {
			event_outbox::table
				.find(id)
				.select((
					event_outbox::attempts,
					event_outbox::last_error,
					event_outbox::next_attempt_at,
					event_outbox::published_at,
					event_outbox::failed_at,
				))
				.first::<Row>(conn)
				.optional()
				.unwrap()
		})
		.await
	}

	/// Claim as a publisher at `now`
	pub async fn claim(&self, limit: i64, now: Timestamp) -> Vec<Claimed> {
		self.sql(move |conn| claim(limit, now, now + LEASE, conn).unwrap())
			.await
	}

	/// The publisher of a service called `test`, to the `events` exchange
	pub fn publisher(&self) -> EventPublisher {
		EventPublisher::new(self.db.clone(), "events", "test")
	}
}

impl Drop for World {
	fn drop(&mut self) {
		let dropped = DbConn::establish(&database_url())
			.map_err(|e| e.to_string())
			.and_then(|mut conn| {
				conn.batch_execute(&format!(
					"DROP SCHEMA {} CASCADE",
					self.schema
				))
				.map_err(|e| e.to_string())
			});

		// A panic here would hide why a test failed
		if let Err(e) = dropped {
			eprintln!("could not drop {}: {e}", self.schema);
		}
	}
}
