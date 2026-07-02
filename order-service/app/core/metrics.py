from prometheus_client import Counter, Gauge, Histogram

# Outbox: aggiornata dal relay ad ogni ciclo di poll.
outbox_pending_total = Gauge(
    "outbox_pending_total",
    "Numero di eventi nell'outbox con status='pending', rilevato all'ultimo poll del relay",
)

outbox_published_total = Counter(
    "outbox_published_total",
    "Totale eventi pubblicati con successo dal relay verso Kafka",
)

# Saga: stato terminale raggiunto.
sagas_total = Counter(
    "sagas_total",
    "Totale saghe per stato terminale raggiunto",
    ["status"],  #
)

saga_compensations_total = Counter(
    "saga_compensations_total",
    "Totale compensation (rollback) per step in cui la saga è fallita",
    ["failed_at"],
)

saga_duration_seconds = Histogram(
    "saga_duration_seconds",
    "Tempo totale dall'avvio al completamento (o fallimento) di una saga",
    buckets=(0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60),
)

# Dead Letter Queue.
dlq_events_total = Counter(
    "dlq_events_total",
    "Totale eventi inviati alla DLQ dopo aver esaurito i retry",
    ["topic"],
)

# Pagamenti.
payment_refunds_total = Counter(
    "payment_refunds_total",
    "Totale tentativi di refund, per esito",
    ["result"],
)
