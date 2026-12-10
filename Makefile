TEST_DATABASE_URL ?= postgres://recordings:recordings@localhost:5432/recordings_test?sslmode=disable

.PHONY: up down test test-unit test-all sim sim-video-2gb logs

up:            ## start Postgres, LocalStack and the service
	docker compose up --build -d

down:
	docker compose down -v

logs:
	docker compose logs -f app

test-unit:     ## tests that need nothing running
	go test -race ./...

test-all:      ## also runs the Postgres tests (needs `docker compose up -d postgres`)
	TEST_DATABASE_URL="$(TEST_DATABASE_URL)" go test -race -count=1 -p 1 ./...

test: test-all

sim:           ## run every partner scenario against the running stack
	docker compose --profile sim run --rm --use-aliases simulator -scenario all

sim-video-2gb:
	docker compose --profile sim run --rm --use-aliases simulator -scenario video -video-mb 2048 -wait 10m
