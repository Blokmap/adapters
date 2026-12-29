//! The outbox queries and the publisher's bookkeeping against a real database

mod common;

use std::sync::mpsc;

use db::DbQueryError;
use diesel::prelude::*;
use events::outbox::OutboxDayCounted;
use events::publisher::{
	Claimed,
	EventPublishRefusal,
	LEASE,
	MAX_ATTEMPTS,
	RETENTION,
	claim,
	delete_published_before,
	occurred_between,
	release,
	stats,
};
use events::schema::event_outbox;
use events::{Event, EventId, EventPayload};
use jiff::civil::date;
use jiff::{SignedDuration, Timestamp};
use uuid::Uuid;

use crate::common::{EVENT_TYPE, World, in_2000, now};

fn ids(claimed: &[Claimed]) -> Vec<EventId> {
	claimed.iter().map(|claimed| claimed.event.id).collect()
}

fn refusal(claimed: &Claimed) -> EventPublishRefusal {
	EventPublishRefusal::new(
		claimed.event.id,
		claimed.event.ty.clone(),
		claimed.attempts,
		"rabbitmq_nacked",
		"the broker refused the event",
	)
}

#[tokio::test]
async fn claims_lease_the_oldest_due_events() {
	let world = World::new();
	let events = world.insert(3).await;
	let now = now();

	// Oldest first, and only as many as asked
	let first = world.claim(2, now).await;
	assert_eq!(ids(&first), events[..2]);
	assert!(first.iter().all(|claimed| claimed.attempts == 0));

	let lease = world.row(events[0]).await.unwrap().next_attempt_at;
	assert_eq!(lease, Some(now + LEASE));

	// Leased events are not claimed again
	assert_eq!(ids(&world.claim(3, now).await), events[2..]);
	assert!(
		world
			.claim(3, now + LEASE - SignedDuration::from_secs(1))
			.await
			.is_empty()
	);

	// Unless their lease ended, eg. as their publisher died
	let later = now + LEASE + SignedDuration::from_secs(1);
	assert_eq!(ids(&world.claim(3, later).await), events);
}

#[tokio::test]
async fn concurrent_claims_skip_each_others_events() {
	let world = World::new();
	let events = world.insert(4).await;
	let now = now();

	let (claimed_tx, claimed_rx) = mpsc::channel();
	let (done_tx, done_rx) = mpsc::channel::<()>();

	// A claim that keeps its rows locked: its transaction stays open until
	// the other claim is done
	let holder = world.run(move |ctx| {
		ctx.transaction::<_, DbQueryError, _>(|ctx| {
			let claimed = claim(2, now, now + LEASE, ctx.conn)?;
			claimed_tx.send(()).unwrap();
			done_rx.recv().unwrap();

			Ok(claimed)
		})
		.unwrap()
	});

	// It neither waits for the locked rows, nor takes them
	let other = world.run(move |ctx| {
		claimed_rx.recv().unwrap();

		let claimed = ctx.transaction::<_, DbQueryError, _>(|ctx| {
			diesel::sql_query("SET LOCAL statement_timeout = '5s'")
				.execute(ctx.conn)?;
			claim(4, now, now + LEASE, ctx.conn)
		});
		// Also if it failed, so the holder never waits forever
		done_tx.send(()).unwrap();

		claimed.unwrap()
	});

	let (held, other) = tokio::join!(holder, other);

	assert_eq!(ids(&held), events[..2]);
	assert_eq!(ids(&other), events[2..]);
}

#[tokio::test]
async fn published_events_stay_published_and_released_ones_return() {
	let world = World::new();
	let events = world.insert(3).await;
	let now = now();

	let claimed = world.claim(3, now).await;
	assert_eq!(claimed.len(), 3);

	// The first was confirmed, the others not sent as the channel failed
	world
		.publisher()
		.settle(
			vec![(events[0], EVENT_TYPE.to_owned())],
			vec![],
			events[1..].to_vec(),
		)
		.await;

	let published = world.row(events[0]).await.unwrap();
	assert!(published.published_at.is_some());
	assert_eq!(published.next_attempt_at, None);

	// Released events are not the events' fault, nor do they wait
	let released = world.row(events[1]).await.unwrap();
	assert_eq!(released.attempts, 0);
	assert_eq!(released.next_attempt_at, None);

	assert_eq!(ids(&world.claim(3, now).await), events[1..]);

	// Releasing a published event leaves it be
	let first = vec![events[0]];
	world.sql(move |conn| release(&first, conn).unwrap()).await;
	assert!(world.row(events[0]).await.unwrap().published_at.is_some());
}

#[tokio::test]
async fn refused_events_back_off_until_they_are_given_up_on() {
	let world = World::new();
	let events = world.insert(1).await;
	let publisher = world.publisher();

	let claimed = world.claim(1, Timestamp::now()).await;
	let before = Timestamp::now();
	publisher.settle(vec![], vec![refusal(&claimed[0])], vec![]).await;
	let after = Timestamp::now();

	let row = world.row(events[0]).await.unwrap();
	assert_eq!(row.attempts, 1);
	assert_eq!(
		row.last_error.as_deref(),
		Some("rabbitmq_nacked: the broker refused the event")
	);
	assert_eq!(row.failed_at, None);
	let next_attempt_at = row.next_attempt_at.unwrap();
	assert!(next_attempt_at >= before + SignedDuration::from_secs(1));
	assert!(next_attempt_at <= after + SignedDuration::from_secs(1));

	// Not before its backoff ends
	assert!(world.claim(1, after).await.is_empty());
	let retried =
		world.claim(1, next_attempt_at + SignedDuration::from_millis(1)).await;
	assert_eq!(retried[0].attempts, 1);

	// The tenth refusal is the last
	let id = events[0];
	world
		.sql(move |conn| {
			diesel::update(event_outbox::table.find(id))
				.set((
					event_outbox::attempts.eq(MAX_ATTEMPTS - 1),
					event_outbox::next_attempt_at.eq(None::<Timestamp>),
				))
				.execute(conn)
				.unwrap();
		})
		.await;

	let last = world.claim(1, Timestamp::now()).await;
	assert_eq!(last[0].attempts, MAX_ATTEMPTS - 1);
	publisher.settle(vec![], vec![refusal(&last[0])], vec![]).await;

	let row = world.row(id).await.unwrap();
	assert_eq!(row.attempts, MAX_ATTEMPTS);
	assert!(row.failed_at.is_some());
	assert_eq!(row.published_at, None);

	// Never claimed again, and counted as failed
	let far_future = Timestamp::now() + SignedDuration::from_hours(24);
	assert!(world.claim(10, far_future).await.is_empty());

	let counted = world.sql(|conn| stats(conn).unwrap()).await;
	assert_eq!(counted.failed, 1);
}

#[tokio::test]
async fn stats_count_the_pending_events() {
	let world = World::new();
	let events = world.insert(2).await;

	let publisher = world.publisher();
	publisher.refresh_stats().await;

	let stats = publisher.stats().unwrap();
	assert_eq!(stats.pending, 2);
	assert_eq!(stats.oldest_occurred_at, Some(in_2000(0)));

	world.set_published_at(events[0], Timestamp::now()).await;
	publisher.refresh_stats().await;
	assert_eq!(publisher.stats().unwrap().oldest_occurred_at, Some(in_2000(1)));
}

#[tokio::test]
async fn the_cleanup_deletes_only_old_published_events() {
	let world = World::new();
	let events = world.insert(5).await;
	let now = now();

	// Three published long ago, one just now, one not at all
	for &id in &events[..3] {
		world.set_published_at(id, in_2000(60)).await;
	}
	world.set_published_at(events[3], now).await;

	// In chunks: fewer than asked once none are left
	let delete = |limit| {
		world.sql(move |conn| {
			delete_published_before(in_2000(120), limit, conn).unwrap()
		})
	};
	assert_eq!(delete(2).await, 2);
	assert_eq!(delete(2).await, 1);
	assert_eq!(delete(2).await, 0);

	for &id in &events[..3] {
		assert!(world.row(id).await.is_none());
	}

	// The publisher's cleanup keeps what is newer than its retention
	let old = world.insert(1).await[0];
	world
		.set_published_at(old, now - RETENTION - SignedDuration::from_secs(60))
		.await;

	world.publisher().clean_up().await;

	assert!(world.row(old).await.is_none());
	assert!(world.row(events[3]).await.is_some());
	assert!(world.row(events[4]).await.is_some());
}

#[tokio::test]
async fn every_day_is_counted_once() {
	let world = World::new();
	let publisher = world.publisher();

	// Three on the first of January 2000, one just after it
	world.insert(3).await;
	let next_day = World::event(in_2000(24 * 60 * 60));
	world.run(|ctx| next_day.emit(ctx).unwrap()).await;

	let counted = || {
		world.sql(|conn| {
			event_outbox::table
				.filter(event_outbox::ty.eq(OutboxDayCounted::TYPE))
				.select(Event::as_select())
				.get_results(conn)
				.unwrap()
		})
	};

	// Not before an hour into the next day
	publisher.count_yesterday("2000-01-02T00:59:00Z".parse().unwrap()).await;
	let first: Vec<Event> = counted().await;
	assert_eq!(first.len(), 1);
	assert_eq!(first[0].subject.as_deref(), Some("1999-12-31"));

	// However often it is asked
	for _ in 0..2 {
		publisher
			.count_yesterday("2000-01-02T01:00:00Z".parse().unwrap())
			.await;
	}

	let counts = counted().await;
	assert_eq!(counts.len(), 2);

	let count = counts
		.iter()
		.find(|event| event.subject.as_deref() == Some("2000-01-01"))
		.unwrap();
	assert_eq!(count.source, "outbox");
	assert_eq!(count.actor_name.as_deref(), Some("event_publisher"));

	let data: OutboxDayCounted =
		serde_json::from_value(count.data.clone()).unwrap();
	assert_eq!(data, OutboxDayCounted { day: date(2000, 1, 1), count: 3 });
}

#[tokio::test]
async fn a_period_is_read_a_page_at_a_time() {
	let world = World::new();
	let events = world.insert(5).await;
	// Whether it was published makes no difference
	world.set_published_at(events[1], now()).await;

	let page = async |after: EventId, limit| {
		world
			.sql(move |conn| {
				let (from, until) = (in_2000(1), in_2000(4));

				occurred_between(from, until, after, limit, conn).unwrap()
			})
			.await
			.iter()
			.map(|event| event.id)
			.collect::<Vec<_>>()
	};

	let first = page(EventId(Uuid::nil()), 2).await;
	assert_eq!(first, events[1..3]);
	assert_eq!(page(first[1], 2).await, events[3..4]);
	assert_eq!(page(events[3], 2).await, []);
}
