# ------ Paths and tools ---------
AIR = air



# ----- Development run using Air -------
.PHONY: run-server run-agent run-test

run-server:
	$(AIR) -c .air.server.toml

run-test:
	go test ./...

run-race-test:
	go test -race ./...

run-agent:
	$(AIR) -c .air.agent.toml

# --- Generate Proto files ----------
.PHONY: proto

proto:
	buf generate


# --- Integration tests (start MinIO first: docker compose -f docker-compose.test.yml up -d) ---
.PHONY: test-server test-integration

test-server-sqlite:
	MAGNETAR_TEST_S3_ENDPOINT=http://localhost:9000 \
	MAGNETAR_TEST_S3_BUCKET=magnetar-test \
	MAGNETAR_TEST_S3_ACCESS_KEY=admin \
	MAGNETAR_TEST_S3_SECRET_KEY=password123 \
	go test -race ./...

test-server-postgresql:
	MAGNETAR_TEST_DATABASE_URL=postgres://postgres:12345678@localhost:5432/magnetar_dev?sslmode=disable
	MAGNETAR_TEST_S3_ENDPOINT=http://localhost:9000 \
	MAGNETAR_TEST_S3_BUCKET=magnetar-test \
	MAGNETAR_TEST_S3_ACCESS_KEY=admin \
	MAGNETAR_TEST_S3_SECRET_KEY=password123 \
	go test -race ./...



test-integration:
	MAGNETAR_TEST_S3_ENDPOINT=http://localhost:9000 \
	MAGNETAR_TEST_S3_BUCKET=magnetar-test \
	MAGNETAR_TEST_S3_ACCESS_KEY=admin \
	MAGNETAR_TEST_S3_SECRET_KEY=password123 \
	go test -tags integration -timeout 8m -race -count=1 -failfast ./tests/integration/... -v


