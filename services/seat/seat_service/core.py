from pydantic_settings import BaseSettings
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from seat_service import SERVICE_NAME, participant
from seat_service.models import Base, Course, SeatHold
from shared.db import make_engine, make_sessionmaker
from shared.runtime import ServiceRuntime
from shared.termination import resolve_in_doubt_forever

SEED_COURSES = [
    (1, "DS301", "Distributed Systems", 30, 120_000),
    (2, "HL302", "High-Load Systems", 5, 120_000),
    (3, "GD201", "Game Development", 1, 80_000),
    (4, "AA210", "Authentication and Authorization", 20, 90_000),
]


class SeatSettings(BaseSettings):
    # Чтение каталога идёт с реплики PostgreSQL; без неё — с primary
    read_database_url: str | None = None
    coordinator_url: str = "http://registration-service:8000"
    in_doubt_after_seconds: float = 15.0


async def seed_courses(session: AsyncSession) -> None:
    if await session.scalar(select(Course.id).limit(1)) is None:
        session.add_all(
            Course(id=id_, code=code, title=title, capacity=capacity, price=price, reserved=0)
            for id_, code, title, capacity, price in SEED_COURSES
        )


runtime = ServiceRuntime(name=SERVICE_NAME, metadata=Base.metadata, produces=True, on_startup=seed_courses)

seat_settings = SeatSettings()
READ_SOURCE = "replica" if seat_settings.read_database_url else "primary"
read_engine = make_engine(seat_settings.read_database_url or runtime.settings.database_url)
read_sessionmaker = make_sessionmaker(read_engine)
runtime.add_shutdown(read_engine.dispose)


async def _termination_job() -> None:
    await resolve_in_doubt_forever(
        sessionmaker=runtime.sessionmaker,
        hold_model=SeatHold,
        commit_fn=participant.commit,
        abort_fn=participant.abort,
        coordinator_url=seat_settings.coordinator_url,
        in_doubt_after=seat_settings.in_doubt_after_seconds,
    )


runtime.add_background(_termination_job)
