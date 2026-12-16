from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from payment_service import SERVICE_NAME
from payment_service.models import PaymentHold, PaymentStatus, Wallet
from shared.db import utcnow
from shared.errors import ProtocolError
from shared.events import TOPIC_PAYMENT, Event, EventType, PaymentCaptured
from shared.outbox import add_event
from shared.tpc import AckResponse, PrepareRequest, Vote, VoteResponse


def _vote(tx_id: UUID, vote: Vote, reason: str | None = None) -> VoteResponse:
    return VoteResponse(tx_id=tx_id, vote=vote, reason=reason)


async def prepare(session: AsyncSession, request: PrepareRequest, *, decline: bool) -> VoteResponse:
    hold = await session.get(PaymentHold, request.tx_id, with_for_update=True)
    if hold is not None:
        if hold.status == PaymentStatus.RELEASED:
            return _vote(request.tx_id, Vote.NO, "transaction already aborted")
        return _vote(request.tx_id, Vote.YES)

    if decline:
        return _vote(request.tx_id, Vote.NO, "payment declined by bank")

    wallet = await session.get(Wallet, request.student_id, with_for_update=True)
    if wallet is None:
        return _vote(request.tx_id, Vote.NO, "wallet not found")
    if wallet.available < request.amount:
        return _vote(request.tx_id, Vote.NO, f"insufficient funds: available {wallet.available}")

    wallet.held += request.amount
    wallet.updated_at = utcnow()
    session.add(
        PaymentHold(
            tx_id=request.tx_id,
            student_id=wallet.student_id,
            amount=request.amount,
            status=PaymentStatus.PREPARED,
        )
    )
    return _vote(request.tx_id, Vote.YES)


async def commit(session: AsyncSession, tx_id: UUID) -> AckResponse:
    hold = await session.get(PaymentHold, tx_id, with_for_update=True)
    if hold is None:
        raise ProtocolError(f"commit for unknown transaction {tx_id}")
    if hold.status == PaymentStatus.RELEASED:
        raise ProtocolError(f"commit for aborted transaction {tx_id}")

    if hold.status == PaymentStatus.PREPARED:
        wallet = await session.get(Wallet, hold.student_id, with_for_update=True)
        if wallet is None:
            raise ProtocolError(f"wallet {hold.student_id} disappeared for {tx_id}")
        # Удержание превращается в списание
        wallet.held -= hold.amount
        wallet.balance -= hold.amount
        wallet.updated_at = utcnow()
        hold.status = PaymentStatus.CAPTURED
        hold.updated_at = utcnow()
        payload = PaymentCaptured(
            tx_id=tx_id, student_id=wallet.student_id, amount=hold.amount, balance_after=wallet.balance
        )
        add_event(
            session,
            TOPIC_PAYMENT,
            Event(
                event_type=EventType.PAYMENT_CAPTURED,
                producer=SERVICE_NAME,
                key=str(wallet.student_id),
                payload=payload.model_dump(mode="json"),
            ),
        )
    return AckResponse(tx_id=tx_id, status=hold.status)


async def abort(session: AsyncSession, tx_id: UUID) -> AckResponse:
    hold = await session.get(PaymentHold, tx_id, with_for_update=True)
    if hold is None:
        session.add(PaymentHold(tx_id=tx_id, status=PaymentStatus.RELEASED))
        return AckResponse(tx_id=tx_id, status=PaymentStatus.RELEASED)
    if hold.status == PaymentStatus.CAPTURED:
        raise ProtocolError(f"abort for committed transaction {tx_id}")

    if hold.status == PaymentStatus.PREPARED:
        wallet = await session.get(Wallet, hold.student_id, with_for_update=True)
        if wallet is not None:
            wallet.held -= hold.amount
            wallet.updated_at = utcnow()
        hold.status = PaymentStatus.RELEASED
        hold.updated_at = utcnow()
    return AckResponse(tx_id=tx_id, status=hold.status)
