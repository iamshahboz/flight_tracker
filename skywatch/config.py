from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # Defaults match docker-compose.yml, so everything works out of the box.
    database_url: str = "postgresql+asyncpg://skywatch:skywatch@localhost:5433/skywatch"
    kafka_bootstrap_servers: str = "localhost:19092"
    redis_url: str = "redis://localhost:6379/0"
    rabbitmq_url: str = "amqp://skywatch:skywatch@localhost:5673/"

    # OpenSky (Step 3). Without credentials the client runs anonymously (400 credits/day).
    opensky_client_id: str | None = None
    opensky_client_secret: str | None = None
    opensky_base_url: str = "https://opensky-network.org/api"
    opensky_token_url: str = (
        "https://auth.opensky-network.org/auth/realms/opensky-network"
        "/protocol/openid-connect/token"
    )
    opensky_timeout_s: float = 20.0

    # Poller (Step 4)
    poller_daily_credit_budget: int = 4000  # a standard account; anonymous is capped at 400
    poller_reserve_fraction: float = 0.1  # never plan to spend the last 10%
    poller_min_interval_s: float = 10.0  # never poll one region faster than this
    kafka_raw_topic: str = "flights.raw"
    kafka_raw_partitions: int = 6

    # Step 5: normalizer
    kafka_positions_topic: str = "flights.positions"
    kafka_positions_partitions: int = 6
    kafka_dlq_topic: str = "flights.dlq"
    normalizer_group: str = "skywatch-normalizer"
    normalizer_batch_size: int = 500
    dedupe_ttl_s: int = 3600

    # Step 6: storage writer
    writer_group: str = "skywatch-writer"
    writer_batch_size: int = 1000

    # Step 8: live feed
    live_stream_enabled: bool = True
    live_max_subscribers: int = 100
    live_queue_size: int = 1000


settings = Settings()