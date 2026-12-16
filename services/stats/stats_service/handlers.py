from sqlalchemy.ext.asyncio import AsyncSession

from shared.db import utcnow
from shared.events import Event, EventType, RegistrationAborted, RegistrationCommitted, SeatAvailabilityChanged
from stats_service.models import CourseStats


async def _stats_for(session: AsyncSession, course_id: int, course_code: str) -> CourseStats:
    stats = await session.get(CourseStats, course_id, with_for_update=True)
    if stats is None:
        stats = CourseStats(course_id=course_id, course_code=course_code, committed=0, aborted=0, revenue=0)
        session.add(stats)
    stats.updated_at = utcnow()
    return stats


async def handle_event(session: AsyncSession, event: Event) -> None:
    match event.event_type:
        case EventType.REGISTRATION_COMMITTED:
            data = event.payload_as(RegistrationCommitted)
            stats = await _stats_for(session, data.course_id, data.course_code)
            stats.committed += 1
            # В событиях schema_version=1 суммы нет — выручку не трогаем
            if data.amount is not None:
                stats.revenue += data.amount
        case EventType.REGISTRATION_ABORTED:
            data = event.payload_as(RegistrationAborted)
            stats = await _stats_for(session, data.course_id, data.course_code)
            stats.aborted += 1
        case EventType.SEAT_AVAILABILITY_CHANGED:
            data = event.payload_as(SeatAvailabilityChanged)
            stats = await _stats_for(session, data.course_id, data.course_code)
            stats.capacity = data.capacity
            stats.reserved = data.reserved
