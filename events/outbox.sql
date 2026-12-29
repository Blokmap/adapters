-- The outbox of a producer. Copy this into a migration of its own, and leave the
-- table out of its schema: see `schema.rs`.
--
-- Constraints are named `type__table__fields`, as in every service.

CREATE TABLE event_outbox (
	id               UUID,
	source           TEXT        NOT NULL,
	ty               TEXT        NOT NULL,
	subject          TEXT,
	actor_type       TEXT        NOT NULL DEFAULT 'anonymous',
	actor_id         UUID,
	actor_name       TEXT,
	-- The actual time, not the start of the transaction as with NOW(), so
	-- events of one transaction keep their order
	occurred_at      TIMESTAMPTZ NOT NULL DEFAULT CLOCK_TIMESTAMP(),
	traceparent      TEXT,
	eventparent      UUID,
	eventroot        UUID,
	data             JSONB       NOT NULL,

	published_at     TIMESTAMPTZ,
	attempts         INTEGER     NOT NULL DEFAULT 0,
	last_error       TEXT,
	failed_at        TIMESTAMPTZ,
	-- When the publisher may claim the row (again): set to a lease while it is
	-- being published, and to a backoff after the broker refused it. NULL:
	-- right away.
	next_attempt_at  TIMESTAMPTZ,

	CONSTRAINT pk__event_outbox PRIMARY KEY (id),

	CONSTRAINT chk__event_outbox__published_or_failed
	CHECK (published_at IS NULL OR failed_at IS NULL),

	CONSTRAINT chk__event_outbox__actor_type
	CHECK (actor_type IN ('user', 'system', 'anonymous')),

	CONSTRAINT chk__event_outbox__valid_actor CHECK (
		(actor_type = 'user' AND actor_id IS NOT NULL AND actor_name IS NULL)
		OR (actor_type = 'system' AND actor_id IS NULL AND actor_name IS NOT NULL)
		OR (actor_type = 'anonymous' AND actor_id IS NULL AND actor_name IS NULL)
	)
);

-- what the publisher polls: small, because published and failed rows drop out
-- of it
CREATE INDEX idx__event_outbox__unpublished ON event_outbox (occurred_at, id)
	WHERE published_at IS NULL AND failed_at IS NULL;

-- what the cleanup deletes by
CREATE INDEX idx__event_outbox__published_at ON event_outbox (published_at)
	WHERE published_at IS NOT NULL;

-- what the failed rows gauge counts by: small, as failed rows need a human
CREATE INDEX idx__event_outbox__failed ON event_outbox (failed_at)
	WHERE failed_at IS NOT NULL;
