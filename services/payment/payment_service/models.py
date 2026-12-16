from datetime import datetime
from enum import StrEnum
from uuid import UUID

from sqlalchemy import BigInteger, CheckConstraint, DateTime, String
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from shared.db import utcnow


class Base(DeclarativeBase):
    pass


class PaymentStatus(StrEnum):
    PREPARED = "PREPARED"
    CAPTURED = "CAPTURED"
    RELEASED = "RELEASED"


class Wallet(Base):
    __tablename__ = "wallets"
    # available = balance - held; held — деньги, зарезервированные PREPARE
    __table_args__ = (CheckConstraint("held >= 0 AND held <= balance", name="ck_wallets_held"),)

    student_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    owner_name: Mapped[str] = mapped_column(String(100))
    balance: Mapped[int] = mapped_column(BigInteger)
    held: Mapped[int] = mapped_column(BigInteger, default=0)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)

    @property
    def available(self) -> int:
        return self.balance - self.held


class PaymentHold(Base):
    __tablename__ = "payment_holds"

    tx_id: Mapped[UUID] = mapped_column(primary_key=True)
    # NULL у «надгробия»: ABORT пришёл раньше PREPARE
    student_id: Mapped[int | None] = mapped_column(BigInteger)
    amount: Mapped[int | None] = mapped_column(BigInteger)
    status: Mapped[str] = mapped_column(String(20))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
