# ShopFlow Distributed

A distributed e-commerce backend demonstrating production-grade patterns:
**SAGA orchestration**, **outbox pattern**, **idempotent consumers**, and **event-driven compensation** across independent microservices.

## Architecture

```
┌─────────────────┐         ┌─────────────────┐
│  Order Service  │         │ Catalog Service  │
│  :8001          │         │ :8002            │
│                 │         │                  │
│  SAGA Orch.     │         │  Stock Reserve   │
│  Outbox Relay   │         │  Outbox Relay    │
│  PostgreSQL     │         │  PostgreSQL      │
└────────┬────────┘         └────────┬─────────┘
         │                           │
         └──────────┬────────────────┘
                    │
             ┌──────▼──────┐
             │    Kafka     │
             │  KRaft mode  │
             └─────────────┘

Payment Simulator (:8003) — called synchronously by the SAGA orchestrator
```

**Services:** Order Service · Catalog Service · Payment Simulator  
**Infra:** Kafka (KRaft, no Zookeeper) · 2 × PostgreSQL · Kafka UI

## Checkout SAGA flow

```
OrderPlaced
  → ReserveStock       (Catalog Service via Kafka command)
  → ProcessPayment     (Payment Simulator via HTTP)
  → ConfirmOrder       (Order Service via Kafka command)

On failure:
  ProcessPayment fails → ReleaseStockCmd + CancelOrderCmd
  ReserveStock fails   → CancelOrderCmd only
```

Each compensation action is emitted via the **outbox pattern** in the same DB transaction as the state update — guaranteeing atomicity without distributed transactions.

## Getting started

```bash
docker compose up --build
```

| Service           | URL                        |
|-------------------|----------------------------|
| Order Service     | http://localhost:8001/docs |
| Catalog Service   | http://localhost:8002/docs |
| Payment Simulator | http://localhost:8003/docs |
| Kafka UI          | http://localhost:8080      |

## Test scenarios

### Scenario 1 — Happy path

```bash
# Create a product
curl -X POST http://localhost:8002/products/ \
  -H "Content-Type: application/json" \
  -d '{"name": "Laptop", "price": 999.99, "stock": 10}'

PRODUCT_ID="<id from response>"

# Place an order
curl -X POST http://localhost:8001/orders/ \
  -H "Content-Type: application/json" \
  -H "X-Idempotency-Key: $(python -c 'import uuid; print(uuid.uuid4())')" \
  -d "{
    \"user_id\": \"00000000-0000-0000-0000-000000000001\",
    \"items\": [{\"product_id\": \"$PRODUCT_ID\", \"quantity\": 1, \"price\": 999.99}],
    \"total\": 999.99
  }"

ORDER_ID="<id from response>"

# Poll order status (~2s for saga to complete)
sleep 2 && curl http://localhost:8001/orders/$ORDER_ID
# Expected: {"status": "CONFIRMED", ...}

# Verify stock decremented
curl http://localhost:8002/products/$PRODUCT_ID
# Expected: stock 9
```

### Scenario 2 — Stock failure (compensation: cancel only)

```bash
# Create product with stock 0
curl -X POST http://localhost:8002/products/ \
  -H "Content-Type: application/json" \
  -d '{"name": "Out of stock", "price": 50.00, "stock": 0}'

# Place order — saga will fail at ReserveStock
# Expected after ~2s: {"status": "CANCELLED"}
```

### Scenario 3 — Payment failure (compensation: release stock + cancel)

```bash
# Set failure rate to 100% in docker-compose.yml:
#   PAYMENT_FAILURE_RATE: "1.0"
# Then: docker compose up -d payment-simulator

# Place order with sufficient stock
# Expected: stock reserved → payment fails → stock released → order CANCELLED
# Verify stock is back to original value after compensation
```

## Running tests

```bash
cd order-service
pip install -r requirements-dev.txt
pytest -v
```

Tests cover all SAGA paths: happy path, stock failure, payment failure, and idempotency.

## Design decisions

**Why SAGA orchestration over choreography?**  
The checkout flow is sequential and critical. An explicit orchestrator (`saga_orchestrator.py`) makes the flow traceable, debuggable, and recoverable from crashes — the saga state is persisted in PostgreSQL after each step. Choreography would scatter the flow logic across services, making failure scenarios harder to reason about.

**Why outbox pattern over direct Kafka publish?**  
Publishing to Kafka and writing to DB are two separate I/O operations — either can fail independently. The outbox pattern writes the event to a local DB table in the same transaction as the business operation, then a relay process publishes it to Kafka. This guarantees atomicity: either both the order and the command are saved, or neither is.

**Why polling for the outbox relay instead of CDC (Debezium)?**  
CDC reads PostgreSQL's WAL directly — lower latency (<100ms) and zero polling overhead. For this portfolio, polling at 1-second intervals is simpler to operate and explain. In production, Debezium would be the natural next step.

**Why separate databases per service?**  
Schema independence. Each service can evolve its schema, run migrations, and deploy without coordinating with other services. A shared DB couples deployment lifecycles and creates implicit dependencies — the main thing microservices exist to avoid.

**Why HTTP (not Kafka) for the payment call?**  
The user needs immediate feedback on payment success or failure. Kafka is async by nature — the response would require a reply topic and correlation IDs, adding complexity with no benefit here. HTTP sync is the right tool for a request-response interaction with a strict latency requirement.

**Why `SELECT FOR UPDATE` on stock reservation?**  
Prevents race conditions when two orders try to reserve the last unit simultaneously. Optimistic locking (version field + retry) would be more scalable but adds retry logic inside the SAGA — pessimistic locking is simpler and correct for this access pattern.

**Why idempotency keys on orders and `processed_events` on consumers?**  
Kafka guarantees at-least-once delivery — the same message can arrive twice. Without idempotency, a network glitch during offset commit would cause double stock reservation or double payment. Every consumer checks `processed_events` before acting and marks the event as processed in the same transaction.

**Why `SAGA_RECOVERY_STUCK_AFTER_SECONDS=300` (5 minutes)?**  
The checkout saga completes in 1–3 seconds under normal conditions. The recovery threshold is intentionally conservative: a saga stuck for 5 minutes is almost certainly broken (lost event, crashed downstream service), not just slow. An aggressive threshold (e.g. 30 seconds) would cause false positives — compensating sagas that are simply experiencing transient delays, releasing stock unnecessarily. 5 minutes gives enough margin for transient Kafka lag, DB slowness, and brief service restarts, while still recovering within a reasonable window. Tune via `SAGA_RECOVERY_STUCK_AFTER_SECONDS` env var based on observed p99 checkout latency in production.

## CI

GitHub Actions runs on every push to `main`:
- Unit tests (Order Service SAGA — all paths)
- Lint (ruff)
- Docker build check (all three services)
