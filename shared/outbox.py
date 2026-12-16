import asyncio
import json
import logging

from aiokafka import AIOKafkaProducer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from shared.db import OutboxMessage, utcnow
from shared.events import Event

log = logging.getLogger(__name__)


def add_event(session: AsyncSession, topic: str, event: Event) -> None:
    """Кладёт событие в outbox в рамках текущей транзакции сервиса."""
    session.add(
        OutboxMessage(
            event_id=event.event_id,
            topic=topic,
            key=event.key,
            payload=event.model_dump(mode="json"),
        )
    )


async def _relay_batch(
    sessionmaker: async_sessionmaker[AsyncSession], producer: AIOKafkaProducer, batch_size: int
) -> int:
    async with sessionmaker() as session, session.begin():
        rows = (
            await session.scalars(
                select(OutboxMessage)
                .where(OutboxMessage.sent_at.is_(None))
                .order_by(OutboxMessage.id)
                .limit(batch_size)
                .with_for_update(skip_locked=True)
            )
        ).all()
        for row in rows:
            await producer.send_and_wait(row.topic, json.dumps(row.payload).encode(), key=row.key.encode())
            row.sent_at = utcnow()
            log.info("published %s to %s", row.payload["event_type"], row.topic)
        return len(rows)


async def relay_forever(
    sessionmaker: async_sessionmaker[AsyncSession],
    producer: AIOKafkaProducer,
    *,
    batch_size: int = 100,
    idle_delay: float = 0.5,
) -> None:
    # Сбой после отправки, но до коммита даст повторную публикацию — консьюмеры идемпотентны
    while True:
        try:
            sent = await _relay_batch(sessionmaker, producer, batch_size)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("outbox relay failed, retrying")
            await asyncio.sleep(2)
            continue
        if sent == 0:
            await asyncio.sleep(idle_delay)
