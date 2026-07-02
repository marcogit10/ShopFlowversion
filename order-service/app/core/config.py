from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        extra="ignore",
    )

    DATABASE_URL: str = Field(default=...)

    SECRET_KEY: str = "dev-secret-key-change-in-production"
    ENV: str = "development"
    LOG_LEVEL: str = "INFO"

    KAFKA_BOOTSTRAP_SERVERS: str = "kafka:9092"
    KAFKA_CONSUMER_GROUP: str = "order-service"

    TOPIC_ORDER_EVENTS: str = "order.events"
    TOPIC_CATALOG_EVENTS: str = "catalog.events"
    TOPIC_SAGA_COMMANDS: str = "saga.commands"
    TOPIC_DLQ: str = "dlq.events"

    PAYMENT_SIMULATOR_URL: str = "http://payment-simulator:8003"

    OUTBOX_POLL_INTERVAL_SECONDS: float = 1.0
    OUTBOX_BATCH_SIZE: int = 50

    CONSUMER_MAX_RETRIES: int = 3
    CONSUMER_RETRY_DELAY_SECONDS: float = 2.0

    SAGA_RECOVERY_INTERVAL_SECONDS: float = 30.0
    SAGA_RECOVERY_STUCK_AFTER_SECONDS: int = 300

settings = Settings()