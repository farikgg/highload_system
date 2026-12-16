from datetime import datetime
from enum import StrEnum
from uuid import UUID

from sqlalchemy import BigInteger, DateTime, Index, PrimaryKeyConstraint, String
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from shared.db import utcnow

REGISTRATION_PARTITIONS = 4


class Base(DeclarativeBase):
    pass


class TxState(StrEnum):
    STARTED = "STARTED"
    COMMIT = "COMMIT"
    ABORT = "ABORT"


class RegistrationStatus(StrEnum):
    PENDING = "PENDING"
    COMMITTED = "COMMITTED"
    ABORTED = "ABORTED"


class TxLog(Base):
    """Журнал координатора: решение фиксируется здесь до рассылки участникам."""

    __tablename__ = "tpc_log"
    __table_args__ = (Index("ix_tpc_log_open", "state", "completed_at"),)

    tx_id: Mapped[UUID] = mapped_column(primary_key=True)
    course_id: Mapped[int] = mapped_column(BigInteger)
    student_id: Mapped[int] = mapped_column(BigInteger)
    state: Mapped[str] = mapped_column(String(10))
    reason: Mapped[str | None] = mapped_column(String(300))
    seat_acked: Mapped[bool] = mapped_column(default=False)
    payment_acked: Mapped[bool] = mapped_column(default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    decided_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class Registration(Base):
    """Партиционирована по HASH(course_id); ключ партиции обязан входить в PK."""

    __tablename__ = "registrations"
    __table_args__ = (
        PrimaryKeyConstraint("course_id", "id"),
        Index("ix_registrations_student", "student_id"),
        {"postgresql_partition_by": "HASH (course_id)"},
    )

    id: Mapped[UUID]
    course_id: Mapped[int] = mapped_column(BigInteger)
    student_id: Mapped[int] = mapped_column(BigInteger)
    course_code: Mapped[str] = mapped_column(String(20))
    amount: Mapped[int] = mapped_column(BigInteger)
    status: Mapped[str] = mapped_column(String(20))
    reason: Mapped[str | None] = mapped_column(String(300))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
