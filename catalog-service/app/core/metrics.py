from prometheus_client import Counter, Gauge

outbox_pending_total = Gauge(
    "outbox_pending_total",
    "Numero di eventi nell'outbox con status='pending', rilevato all'ultimo poll del relay",
)

outbox_published_total = Counter(
    "outbox_published_total",
    "Totale eventi pubblicati con successo dal relay verso Kafka",
)

dlq_events_total = Counter(
    "dlq_events_total",
    "Totale eventi inviati alla DLQ dopo aver esaurito i retry",
    ["topic"],
)

reservation_results_total = Counter(
    "reservation_results_total",
    "Totale richieste di prenotazione stock, per esito",
    ["result"],
)
