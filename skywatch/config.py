from pydantic_settings import BaseSettings, SettingsConfigDict 

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # Defaults match docker-compose.yml, so everything works out of the box.
    database_url: str = "postgresql+asyncpg://skywatch:skywatch@localhost:5433/skywatch"
    kafka_bootstrap_servers: str = "localhost:19092"
    redis_url: str = "redis://localhost:6379/0"
    rabbitmq_url: str = "amqp://skywatch:skywatch@localhost:5673/"

    # OpenSky OAuth2 client credentials (used from Step 3)
    opensky_client_id: str | None = None
    opensky_client_secret: str | None = None


settings = Settings()