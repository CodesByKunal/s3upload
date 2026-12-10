SCENARIO ?= all
PSQL = docker compose exec -T postgres psql -U recordings -d recordings -P pager=off

.PHONY: up down logs sim status files test

up:        ## start Postgres, S3 (LocalStack) and the service
	docker compose up --build -d

down:      ## stop and delete everything
	docker compose down -v

logs:      ## follow the service's logs
	docker compose logs -f app

sim:       ## send test webhooks: make sim SCENARIO=audio|video|duplicate|partial|expired|all
	docker compose --profile sim run --rm --use-aliases simulator -scenario $(SCENARIO)

status:    ## show every recording and its state
	$(PSQL) -c "SELECT pharmacy_order_id, recording_type AS type, status, attempts, size_bytes, s3_key, last_error FROM recordings ORDER BY created_at"

files:     ## list the bucket and download the stored files to ./downloads
	docker compose exec -T localstack awslocal s3 ls --recursive --human-readable s3://consultation-recordings-local/
	rm -rf downloads && docker compose exec -T localstack sh -c "rm -rf /tmp/dl && awslocal s3 cp --quiet --recursive s3://consultation-recordings-local/recordings /tmp/dl"
	docker compose cp localstack:/tmp/dl downloads
	@echo "Saved to ./downloads — open them with any media player."

test:      ## run the tests (the database tests need `make up` first)
	TEST_DATABASE_URL=postgres://recordings:recordings@localhost:5432/recordings_test?sslmode=disable go test -count=1 ./...
