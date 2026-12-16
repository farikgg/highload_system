from datetime import datetime

from sqlalchemy import BigInteger, DateTime, String
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from shared.db import utcnow


class Base(DeclarativeBase):
    pass


class CourseStats(Base):
    """Read-модель (CQRS): строится только из событий, источник правды — сервисы-владельцы."""

    __tablename__ = "course_stats"

    course_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    course_code: Mapped[str] = mapped_column(String(20))
    committed: Mapped[int] = mapped_column(default=0)
    aborted: Mapped[int] = mapped_column(default=0)
    revenue: Mapped[int] = mapped_column(BigInteger, default=0)
    capacity: Mapped[int | None]
    reserved: Mapped[int | None]
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
