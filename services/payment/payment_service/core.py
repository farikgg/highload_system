from pydantic_settings import BaseSettings
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from payment_service import SERVICE_NAME, participant
from payment_service.models import Base, PaymentHold, Wallet
from shared.runtime import ServiceRuntime
from shared.termination import resolve_in_doubt_forever


class PaymentSettings(BaseSettings):
    coordinator_url: str = "http://registration-service:8000"
    in_doubt_after_seconds: float = 15.0


# У студентов 1..55 хватает денег на курс, у 56..60 — нет (сценарий «недостаточно средств»)
RICH_STUDENTS = range(1, 56)
POOR_STUDENTS = range(56, 61)


async def seed_wallets(session: AsyncSession) -> None:
    if await session.scalar(select(Wallet.student_id).limit(1)) is None:
        session.add_all(
            Wallet(student_id=i, owner_name=f"Student {i}", balance=500_000, held=0) for i in RICH_STUDENTS
        )
        session.add_all(
            Wallet(student_id=i, owner_name=f"Student {i}", balance=10_000, held=0) for i in POOR_STUDENTS
        )


runtime = ServiceRuntime(name=SERVICE_NAME, metadata=Base.metadata, produces=True, on_startup=seed_wallets)
payment_settings = PaymentSettings()


async def _termination_job() -> None:
    await resolve_in_doubt_forever(
        sessionmaker=runtime.sessionmaker,
        hold_model=PaymentHold,
        commit_fn=participant.commit,
        abort_fn=participant.abort,
        coordinator_url=payment_settings.coordinator_url,
        in_doubt_after=payment_settings.in_doubt_after_seconds,
    )


runtime.add_background(_termination_job)
