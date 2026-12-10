from prometheus_client import Counter, Gauge, Histogram

HTTP_REQUESTS_TOTAL = Counter(
    "payledger_http_requests_total",
    "Total HTTP requests processed by PayLedger API",
    ["method", "path", "status"],
)

HTTP_REQUEST_DURATION_SECONDS = Histogram(
    "payledger_http_request_duration_seconds",
    "HTTP request latency in seconds",
    ["method", "path"],
    buckets=(0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5),
)

TRANSFERS_TOTAL = Counter(
    "payledger_transfers_total",
    "Transfer requests by outcome",
    ["outcome"],  # completed, rate_limited, failed
)

OUTBOX_EVENTS_GAUGE = Gauge(
    "payledger_outbox_events",
    "Current count of outbox events by status",
    ["status"],  # PENDING, DELIVERED, DLQ
)

DB_POOL_CONNECTIONS = Gauge(
    "payledger_db_pool_connections",
    "Current asyncpg connection pool state",
    ["state"],  # active, idle
)

WEBHOOK_DELIVERIES_TOTAL = Counter(
    "payledger_webhook_deliveries_total",
    "Webhook delivery attempts by outcome",
    ["outcome"],  # delivered, retry, dlq
)

WEBHOOK_DELIVERY_DURATION_SECONDS = Histogram(
    "payledger_webhook_delivery_duration_seconds",
    "Outbound merchant webhook HTTP latency in seconds",
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)
