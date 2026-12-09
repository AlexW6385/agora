.PHONY: proto test test-integration up down reset logs k8s-up k8s-down smoke verify bench chaos

proto:
	./scripts/generate-proto.sh

test:
	go test ./...

# Needs Postgres and Redis, e.g. from `make up`.
test-integration:
	TEST_DATABASE_URL=postgres://agora:agora@localhost:5432/postgres?sslmode=disable \
	TEST_REDIS_ADDR=localhost:6379 go test -race ./...

up:
	docker compose up -d --build

down:
	docker compose down

reset:
	docker compose down -v

logs:
	docker compose logs -f

# Deploy to the current kubectl context (for example a kind cluster).
k8s-up:
	docker build -t agora:dev .
	kubectl apply -k deploy/k8s/dev

k8s-down:
	kubectl delete -k deploy/k8s/dev

smoke:
	go run ./loadtest smoke

verify:
	kubectl -n agora run reconcile-once --image=agora:dev --restart=Never --command -- reconciler -once

bench:
	go run ./loadtest trade -agents 200 -markets 20 -c 64 -d 60s

chaos:
	go run ./loadtest chaos -agents 100 -markets 10 -c 32 -d 60s
