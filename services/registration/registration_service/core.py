import asyncio
import logging
from datetime import timedelta

import httpx
from pydantic_settings import BaseSettings
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from registration_service import SERVICE_NAME
from registration_service.clients import CatalogClient, ParticipantClient
from registration_service.coordinator import Coordinator
from registration_service.crash import crash
from registration_service.models import REGISTRATION_PARTITIONS, Base
from shared.runtime import ServiceRuntime

log = logging.getLogger(__name__)


class CoordinatorSettings(BaseSettings):
    seat_url: str = "http://seat-service:8000"
    payment_url: str = "http://payment-service:8000"
    prepare_timeout_seconds: float = 3.0
    decision_timeout_seconds: float = 3.0
    recovery_interval_seconds: float = 2.0
    # STARTED старше этого считается брошенным; должно быть заметно больше prepare_timeout
    stale_started_seconds: float = 10.0


async def create_partitions(session: AsyncSession) -> None:
    for remainder in range(REGISTRATION_PARTITIONS):
        await session.execute(
            text(
                f"CREATE TABLE IF NOT EXISTS registrations_p{remainder} PARTITION OF registrations "
                f"FOR VALUES WITH (MODULUS {REGISTRATION_PARTITIONS}, REMAINDER {remainder})"
            )
        )


settings = CoordinatorSettings()
runtime = ServiceRuntime(name=SERVICE_NAME, metadata=Base.metadata, produces=True, on_startup=create_partitions)

seat_http = httpx.AsyncClient(base_url=settings.seat_url, timeout=settings.decision_timeout_seconds)
payment_http = httpx.AsyncClient(base_url=settings.payment_url, timeout=settings.decision_timeout_seconds)

coordinator = Coordinator(
    sessionmaker=runtime.sessionmaker,
    catalog=CatalogClient(seat_http),
    seat=ParticipantClient("seat-service", seat_http, settings.prepare_timeout_seconds),
    payment=ParticipantClient("payment-service", payment_http, settings.prepare_timeout_seconds),
    crash=crash,
)


async def _recovery_job() -> None:
    # Первый проход сразу после старта: все STARTED остались от упавшего процесса
    stale_after = timedelta(0)
    while True:
        try:
            await coordinator.recover_once(stale_after=stale_after)
        except asyncio.CancelledError:
            raise
        except (SQLAlchemyError, RuntimeError):
            log.exception("recovery pass failed")
        stale_after = timedelta(seconds=settings.stale_started_seconds)
        await asyncio.sleep(settings.recovery_interval_seconds)


async def _close_http() -> None:
    await seat_http.aclose()
    await payment_http.aclose()


runtime.add_background(_recovery_job)
runtime.add_shutdown(_close_http)
