from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from seat_service import SERVICE_NAME
from seat_service.models import ACTIVE_HOLD_STATUSES, Course, HoldStatus, SeatHold
from shared.db import utcnow
from shared.errors import ProtocolError
from shared.events import TOPIC_SEAT, Event, EventType, SeatAvailabilityChanged
from shared.outbox import add_event
from shared.tpc import AckResponse, PrepareRequest, Vote, VoteResponse


def _vote(tx_id: UUID, vote: Vote, reason: str | None = None) -> VoteResponse:
    return VoteResponse(tx_id=tx_id, vote=vote, reason=reason)


def _publish_availability(session: AsyncSession, course: Course) -> None:
    payload = SeatAvailabilityChanged(
        course_id=course.id, course_code=course.code, capacity=course.capacity, reserved=course.reserved
    )
    add_event(
        session,
        TOPIC_SEAT,
        Event(
            event_type=EventType.SEAT_AVAILABILITY_CHANGED,
            producer=SERVICE_NAME,
            key=str(course.id),
            payload=payload.model_dump(mode="json"),
        ),
    )


async def prepare(session: AsyncSession, request: PrepareRequest) -> VoteResponse:
    hold = await session.get(SeatHold, request.tx_id, with_for_update=True)
    if hold is not None:
        # Повторный PREPARE — тот же голос; надгробие — ABORT уже был, запоздалый PREPARE отклоняем
        if hold.status == HoldStatus.RELEASED:
            return _vote(request.tx_id, Vote.NO, "transaction already aborted")
        return _vote(request.tx_id, Vote.YES)

    # Блокировка строки курса сериализует конкурентные регистрации на один курс
    course = await session.get(Course, request.course_id, with_for_update=True)
    if course is None:
        return _vote(request.tx_id, Vote.NO, "course not found")

    duplicate = await session.scalar(
        select(SeatHold.tx_id).where(
            SeatHold.course_id == course.id,
            SeatHold.student_id == request.student_id,
            SeatHold.status.in_(ACTIVE_HOLD_STATUSES),
        )
    )
    if duplicate is not None:
        return _vote(request.tx_id, Vote.NO, "student already registered for this course")
    if course.reserved >= course.capacity:
        return _vote(request.tx_id, Vote.NO, f"no free seats ({course.capacity}/{course.capacity})")

    course.reserved += 1
    course.updated_at = utcnow()
    session.add(
        SeatHold(
            tx_id=request.tx_id,
            course_id=course.id,
            student_id=request.student_id,
            status=HoldStatus.PREPARED,
        )
    )
    return _vote(request.tx_id, Vote.YES)


async def commit(session: AsyncSession, tx_id: UUID) -> AckResponse:
    hold = await session.get(SeatHold, tx_id, with_for_update=True)
    if hold is None:
        raise ProtocolError(f"commit for unknown transaction {tx_id}")
    if hold.status == HoldStatus.RELEASED:
        raise ProtocolError(f"commit for aborted transaction {tx_id}")

    if hold.status == HoldStatus.PREPARED:
        hold.status = HoldStatus.CONFIRMED
        hold.updated_at = utcnow()
        course = await session.get(Course, hold.course_id)
        if course is not None:
            _publish_availability(session, course)
    return AckResponse(tx_id=tx_id, status=hold.status)


async def abort(session: AsyncSession, tx_id: UUID) -> AckResponse:
    hold = await session.get(SeatHold, tx_id, with_for_update=True)
    if hold is None:
        session.add(SeatHold(tx_id=tx_id, status=HoldStatus.RELEASED))
        return AckResponse(tx_id=tx_id, status=HoldStatus.RELEASED)
    if hold.status == HoldStatus.CONFIRMED:
        raise ProtocolError(f"abort for committed transaction {tx_id}")

    if hold.status == HoldStatus.PREPARED:
        course = await session.get(Course, hold.course_id, with_for_update=True)
        hold.status = HoldStatus.RELEASED
        hold.updated_at = utcnow()
        if course is not None:
            course.reserved -= 1
            course.updated_at = utcnow()
            _publish_availability(session, course)
    return AckResponse(tx_id=tx_id, status=hold.status)
