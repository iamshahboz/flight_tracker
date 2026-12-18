"""One async check per backing service. Each returns a short detail string or raises."""
import aio_pika
import redis.asyncio as redis
from aiokafka.admin import AIOKafkaAdminClient
from sqlalchemy import text

from skywatch.config import settings
from skywatch.db import engine

async def check_postgres() -> str:
    """Connectivity check. Extensions are created by the Alembic migration (Step 2),
    so a fresh database legitimately has none yet; we report them instead of failing."""
    async with engine.connect() as conn:
        result = await conn.execute(
            text("SELECT extname, extversion FROM pg_extension "
                 "WHERE extname IN ('postgis', 'timescaledb') ORDER BY extname")
        )
        found = [f"{row.extname} {row.extversion}" for row in result]
    return ", ".join(found) if found else "connected (extensions not created yet)"


async def check_kafka() -> str:
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap_servers)
    try:
        await admin.start()
        topics = await admin.list_topics()
    finally:
        await admin.close()
    return f"{len(topics)} topics"


async def check_redis() -> str:
    client = redis.from_url(settings.redis_url)
    try:
        await client.ping()
        info = await client.info("server")
    finally:
        await client.aclose()
    return f"redis {info['redis_version']}"


async def check_rabbitmq() -> str:
    connection = await aio_pika.connect(settings.rabbitmq_url, timeout=3)
    await connection.close()
    return "connected"


ALL = {
    "postgres": check_postgres,
    "kafka": check_kafka,
    "redis": check_redis,
    "rabbitmq": check_rabbitmq,
}