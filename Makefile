.PHONY: lint lint-fix fmt fmt-check test test-db-up test-db-down test-broker test-broker-up test-broker-down

CLIPPY_ALLOW = -A clippy::wildcard-imports -A clippy::missing_errors_doc -A clippy::redundant_field_names -A clippy::doc_markdown -A clippy::tabs_in_doc_comments
CLIPPY_FLAGS = -W clippy::pedantic $(CLIPPY_ALLOW) -D warnings

# The server of `test-db-up`, unless another one is set. Tests only use schemas
# of their own on it, named `test_outbox_*`
test test-broker: export DATABASE_URL ?= postgresql://test:test@localhost:4103/test
# The broker of `test-broker-up`, unless another one is set. Tests only use
# exchanges and queues of their own on it
test-broker: export RABBITMQ_URL ?= amqp://guest:guest@localhost:5674/%2f
test-broker: export RABBITMQ_MANAGEMENT_URL ?= http://localhost:15674

lint:
	cargo clippy --workspace --all-targets --all-features --locked -- $(CLIPPY_FLAGS)

lint-fix:
	cargo clippy --workspace --all-targets --all-features --locked --fix -- $(CLIPPY_FLAGS)

fmt:
	cargo fmt

fmt-check:
	cargo fmt --check

test:
	cargo test --workspace --all-targets --all-features --locked

# In memory and without any durability, as nothing in it has to last
# Sleep 2 to give it time to start up
test-db-up:
	docker run --rm --detach \
		--name blokmap-adapters-test-db \
		--publish 127.0.0.1:4103:5432 \
		--tmpfs /var/lib/postgresql \
		-e POSTGRES_USER=test \
		-e POSTGRES_PASSWORD=test \
		-e POSTGRES_DB=test \
		postgres:18 \
		-c fsync=off -c synchronous_commit=off -c full_page_writes=off \
		-c max_connections=200 \
		&& sleep 2

test-db-down:
	docker stop blokmap-adapters-test-db

# Only the tests that need RabbitMQ, which `test` skips
test-broker:
	cargo test --workspace --all-features --locked --test broker_tests -- --ignored --test-threads=1

# With the management plugin, which some tests use. Waits until it has started:
# its own `rabbitmqctl` can't be used for that, as the broker fails to start if
# that runs first
test-broker-up:
	docker run --rm --detach \
		--name blokmap-adapters-test-rabbitmq \
		--publish 127.0.0.1:5674:5672 \
		--publish 127.0.0.1:15674:15672 \
		rabbitmq:4-management-alpine
	timeout 60 sh -c 'until docker logs blokmap-adapters-test-rabbitmq 2>&1 \
		| grep -q "Server startup complete"; do sleep 1; done'

test-broker-down:
	docker stop blokmap-adapters-test-rabbitmq
