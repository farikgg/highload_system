from datetime import datetime
from enum import StrEnum
from uuid import UUID

from sqlalchemy import BigInteger, CheckConstraint, DateTime, Index, String, text
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from shared.db import utcnow


class Base(DeclarativeBase):
    pass


class HoldStatus(StrEnum):
    PREPARED = "PREPARED"
    CONFIRMED = "CONFIRMED"
    RELEASED = "RELEASED"


ACTIVE_HOLD_STATUSES = (HoldStatus.PREPARED, HoldStatus.CONFIRMED)


class Course(Base):
    __tablename__ = "courses"
    __table_args__ = (CheckConstraint("reserved >= 0 AND reserved <= capacity", name="ck_courses_reserved"),)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    code: Mapped[str] = mapped_column(String(20), unique=True)
    title: Mapped[str] = mapped_column(String(200))
    capacity: Mapped[int]
    price: Mapped[int] = mapped_column(BigInteger)
    reserved: Mapped[int] = mapped_column(default=0)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class SeatHold(Base):
    __tablename__ = "seat_holds"
    __table_args__ = (
        # Один студент — одно активное место на курсе
        Index(
            "uq_seat_holds_active_student",
            "course_id",
            "student_id",
            unique=True,
            postgresql_where=text("status IN ('PREPARED', 'CONFIRMED')"),
        ),
    )

    tx_id: Mapped[UUID] = mapped_column(primary_key=True)
    # NULL у «надгробия»: ABORT пришёл раньше PREPARE
    course_id: Mapped[int | None] = mapped_column(BigInteger)
    student_id: Mapped[int | None] = mapped_column(BigInteger)
    status: Mapped[str] = mapped_column(String(20))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
