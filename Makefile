.PHONY: docker-up docker-down vault-init build run-order run-notification test-order check-all

docker-up:
	docker-compose up -d

docker-down:
	docker-compose down -v

vault-init:
	./scripts/vault-init.sh

build:
	cd services/shared && go build ./...
	cd services/order-service && go build -o ../../bin/order-service main.go
	cd services/notification-service && go build -o ../../bin/notification-service main.go

run-order:
	cd services/order-service && \
	VAULT_ADDR=http://localhost:8200 \
	VAULT_TOKEN_PATH=../../.vault-token \
	OTEL_EXPORTER_OTLP_ENDPOINT=localhost:4317 \
	go run main.go

run-notification:
	cd services/notification-service && \
	VAULT_ADDR=http://localhost:8200 \
	VAULT_TOKEN_PATH=../../.vault-token \
	OTEL_EXPORTER_OTLP_ENDPOINT=localhost:4317 \
	go run main.go

test-order:
	@echo "Testing Order placement through KrakenD Gateway (port 8000)..."
	curl -i -X POST http://localhost:8000/api/v1/orders \
		-H "Content-Type: application/json" \
		-H "X-Idempotency-Key: idemp-key-$$(date +%s)" \
		-d '{"customer_id": "cust-999", "total_amount": 149.50}'

test-idempotency:
	@KEY="idemp-key-static-123"; \
	echo "First request with key $$KEY:"; \
	curl -i -X POST http://localhost:8000/api/v1/orders \
		-H "Content-Type: application/json" \
		-H "X-Idempotency-Key: $$KEY" \
		-d '{"customer_id": "cust-111", "total_amount": 10.00}'; \
	echo -e "\n\nSecond request with SAME key $$KEY (should be cached response):"; \
	curl -i -X POST http://localhost:8000/api/v1/orders \
		-H "Content-Type: application/json" \
		-H "X-Idempotency-Key: $$KEY" \
		-d '{"customer_id": "cust-111", "total_amount": 10.00}'
