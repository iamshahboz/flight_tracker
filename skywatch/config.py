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


settings = Settings()