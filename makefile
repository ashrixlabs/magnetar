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