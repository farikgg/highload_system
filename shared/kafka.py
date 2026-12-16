import asyncio
import logging
from collections.abc import Awaitable, Callable, Sequence
from contextlib import suppress
from typing import TypeVar

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord
from aiokafka.errors import KafkaConnectionError
from pydantic import ValidationError
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from shared.db import ProcessedEvent
from shared.events import Event

log = logging.getLogger(__name__)

Handler = Callable[[AsyncSession, Event], Awaitable[None]]
Client = TypeVar("Client", AIOKafkaProducer, AIOKafkaConsumer)

MAX_HANDLER_ATTEMPTS = 3


async def start_with_retry(
    factory: Callable[[], Client], name: str, attempts: int = 30, delay: float = 3.0
) -> Client:
    for attempt in range(1, attempts + 1):
        client = factory()
        try:
            await client.start()
            return client
        except KafkaConnectionError as exc:
            log.warning("%s: Kafka unavailable (%d/%d): %s", name, attempt, attempts, exc)
            with suppress(Exception):
                await client.stop()
            await asyncio.sleep(delay)
    raise RuntimeError(f"{name}: could not connect to Kafka after {attempts} attempts")


def make_producer(bootstrap_servers: str, client_id: str) -> AIOKafkaProducer:
    # acks=all: запись подтверждается всеми in-sync репликами (min.insync.replicas=2)
    return AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers,
        client_id=client_id,
        acks="all",
        enable_idempotence=True,
    )


async def _process(
    record: ConsumerRecord, sessionmaker: async_sessionmaker[AsyncSession], handler: Handler
) -> None:
    try:
        event = Event.model_validate_json(record.value)
    except ValidationError:
        log.error("invalid event skipped: topic=%s offset=%s", record.topic, record.offset)
        return

    for attempt in range(1, MAX_HANDLER_ATTEMPTS + 1):
        try:
            async with sessionmaker() as session, session.begin():
                # Отметка об обработке и бизнес-изменение — в одной транзакции
                is_new = await session.scalar(
                    insert(ProcessedEvent)
                    .values(event_id=event.event_id, event_type=event.event_type)
                    .on_conflict_do_nothing()
                    .returning(ProcessedEvent.event_id)
                )
                if is_new is None:
                    log.info("duplicate %s skipped: %s", event.event_type, event.event_id)
                    return
                await handler(session, event)
            log.info("handled %s v%d (%s)", event.event_type, event.schema_version, event.event_id)
            return
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("handler failed (%d/%d)", attempt, MAX_HANDLER_ATTEMPTS)
            await asyncio.sleep(attempt)

    log.error("event %s skipped after %d attempts", event.event_id, MAX_HANDLER_ATTEMPTS)


async def consume_forever(
    bootstrap_servers: str,
    group_id: str,
    topics: Sequence[str],
    sessionmaker: async_sessionmaker[AsyncSession],
    handler: Handler,
) -> None:
    consumer = await start_with_retry(
        lambda: AIOKafkaConsumer(
            *topics,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            client_id=group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        ),
        f"{group_id} consumer",
    )
    log.info("subscribed to %s", ", ".join(topics))
    try:
        async for record in consumer:
            await _process(record, sessionmaker, handler)
            # Offset фиксируем только после обработки: at-least-once
            await consumer.commit()
    finally:
        await consumer.stop()
