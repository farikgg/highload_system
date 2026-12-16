import asyncio
import logging
from datetime import timedelta
from uuid import UUID, uuid4

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from registration_service import SERVICE_NAME
from registration_service.clients import CatalogClient, CourseInfo, ParticipantClient
from registration_service.crash import CrashInjector, CrashPoint
from registration_service.models import Registration, RegistrationStatus, TxLog, TxState
from shared.db import utcnow
from shared.events import TOPIC_REGISTRATION, Event, EventType, RegistrationAborted, RegistrationCommitted
from shared.outbox import add_event
from shared.tpc import Decision, PrepareRequest, Vote, VoteResponse

log = logging.getLogger(__name__)

PRESUMED_ABORT_REASON = "coordinator crashed before decision (presumed abort)"


class CourseNotFound(Exception):
    pass


class Coordinator:
    """Координатор 2PC: PREPARE → решение в журнал → COMMIT/ABORT до подтверждения."""

    def __init__(
        self,
        *,
        sessionmaker: async_sessionmaker[AsyncSession],
        catalog: CatalogClient,
        seat: ParticipantClient,
        payment: ParticipantClient,
        crash: CrashInjector,
    ) -> None:
        self._sessionmaker = sessionmaker
        self._catalog = catalog
        self._crash = crash
        # Имя участника → флаг подтверждения в журнале
        self._participants = {"seat_acked": seat, "payment_acked": payment}

    async def register(self, student_id: int, course_id: int) -> Registration:
        course = await self._catalog.get_course(course_id)
        if course is None:
            raise CourseNotFound(course_id)

        tx_id = uuid4()
        await self._begin(tx_id, student_id, course)

        request = PrepareRequest(tx_id=tx_id, student_id=student_id, course_id=course_id, amount=course.price)
        votes = await asyncio.gather(*(p.prepare(request) for p in self._participants.values()))
        self._crash.hit(CrashPoint.AFTER_VOTES)

        decision, reason = self._decide_from_votes(votes)
        final = await self._record_decision(tx_id, decision, reason)
        self._crash.hit(CrashPoint.AFTER_DECISION)

        await self.complete(tx_id, final)
        return await self._load_registration(tx_id, course_id)

    async def _begin(self, tx_id: UUID, student_id: int, course: CourseInfo) -> None:
        async with self._sessionmaker() as session, session.begin():
            session.add(TxLog(tx_id=tx_id, course_id=course.id, student_id=student_id, state=TxState.STARTED))
            session.add(
                Registration(
                    id=tx_id,
                    course_id=course.id,
                    student_id=student_id,
                    course_code=course.code,
                    amount=course.price,
                    status=RegistrationStatus.PENDING,
                )
            )

    @staticmethod
    def _decide_from_votes(votes: list[VoteResponse]) -> tuple[TxState, str | None]:
        rejected = [v.reason or "voted NO" for v in votes if v.vote != Vote.YES]
        if rejected:
            return TxState.ABORT, "; ".join(rejected)
        return TxState.COMMIT, None

    async def _record_decision(self, tx_id: UUID, decision: TxState, reason: str | None) -> TxState:
        """Точка невозврата. CAS по state=STARTED: решение принимается ровно один раз."""
        async with self._sessionmaker() as session, session.begin():
            log_row = await session.scalar(
                update(TxLog)
                .where(TxLog.tx_id == tx_id, TxLog.state == TxState.STARTED)
                .values(state=decision, reason=reason, decided_at=utcnow())
                .returning(TxLog)
            )
            if log_row is None:
                current = await session.scalar(select(TxLog.state).where(TxLog.tx_id == tx_id))
                log.warning("tx %s already decided as %s", tx_id, current)
                return TxState(current)

            registration = await session.get(Registration, (log_row.course_id, tx_id), with_for_update=True)
            if registration is None:
                raise RuntimeError(f"registration {tx_id} missing for decided transaction")
            registration.status = (
                RegistrationStatus.COMMITTED if decision == TxState.COMMIT else RegistrationStatus.ABORTED
            )
            registration.reason = reason
            registration.updated_at = utcnow()
            add_event(session, TOPIC_REGISTRATION, self._decision_event(registration))

        log.info("tx %s decided %s%s", tx_id, decision, f" ({reason})" if reason else "")
        return decision

    @staticmethod
    def _decision_event(registration: Registration) -> Event:
        if registration.status == RegistrationStatus.COMMITTED:
            event_type, version = EventType.REGISTRATION_COMMITTED, 2
            payload = RegistrationCommitted(
                registration_id=registration.id,
                student_id=registration.student_id,
                course_id=registration.course_id,
                course_code=registration.course_code,
                amount=registration.amount,
            ).model_dump(mode="json")
        else:
            event_type, version = EventType.REGISTRATION_ABORTED, 1
            payload = RegistrationAborted(
                registration_id=registration.id,
                student_id=registration.student_id,
                course_id=registration.course_id,
                course_code=registration.course_code,
                reason=registration.reason or "aborted",
            ).model_dump(mode="json")
        return Event(
            event_type=event_type,
            schema_version=version,
            producer=SERVICE_NAME,
            key=str(registration.course_id),
            payload=payload,
        )

    async def complete(self, tx_id: UUID, decision: TxState) -> bool:
        """Фаза 2: рассылает решение тем, кто ещё не подтвердил. True — все подтвердили."""
        async with self._sessionmaker() as session:
            log_row = await session.get(TxLog, tx_id)
        if log_row is None:
            raise RuntimeError(f"tx {tx_id} not found in coordinator log")

        pending = {flag: p for flag, p in self._participants.items() if not getattr(log_row, flag)}
        commit = decision == TxState.COMMIT
        results = await asyncio.gather(*(p.send_decision(tx_id, commit) for p in pending.values()))
        acked = {flag: True for flag, ok in zip(pending, results, strict=True) if ok}
        all_acked = len(acked) == len(pending)

        if acked or all_acked:
            values: dict = dict(acked)
            if all_acked:
                values["completed_at"] = utcnow()
            async with self._sessionmaker() as session, session.begin():
                await session.execute(update(TxLog).where(TxLog.tx_id == tx_id).values(**values))
        return all_acked

    async def recover_once(self, *, stale_after: timedelta) -> None:
        """Presumed abort для зависших STARTED + досылка решений без подтверждений."""
        threshold = utcnow() - stale_after
        async with self._sessionmaker() as session:
            stale = list(
                await session.scalars(
                    select(TxLog.tx_id).where(TxLog.state == TxState.STARTED, TxLog.created_at < threshold)
                )
            )
            unfinished = (
                await session.execute(
                    select(TxLog.tx_id, TxLog.state).where(
                        TxLog.state.in_((TxState.COMMIT, TxState.ABORT)), TxLog.completed_at.is_(None)
                    )
                )
            ).all()

        for tx_id in stale:
            decision = await self._record_decision(tx_id, TxState.ABORT, PRESUMED_ABORT_REASON)
            await self.complete(tx_id, decision)
        for tx_id, state in unfinished:
            if await self.complete(tx_id, TxState(state)):
                log.info("recovery: tx %s completed (%s)", tx_id, state)

    async def decision_for(self, tx_id: UUID) -> Decision:
        """Ответ участнику в протоколе завершения. Нет записи — значит ABORT (presumed abort)."""
        async with self._sessionmaker() as session:
            state = await session.scalar(select(TxLog.state).where(TxLog.tx_id == tx_id))
        if state is None or state == TxState.ABORT:
            return Decision.ABORT
        if state == TxState.COMMIT:
            return Decision.COMMIT
        return Decision.PENDING

    async def _load_registration(self, tx_id: UUID, course_id: int) -> Registration:
        async with self._sessionmaker() as session:
            registration = await session.get(Registration, (course_id, tx_id))
        if registration is None:
            raise RuntimeError(f"registration {tx_id} disappeared")
        return registration
