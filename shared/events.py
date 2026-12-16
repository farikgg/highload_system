from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, TypeVar
from uuid import UUID, uuid4

from pydantic import BaseModel, Field

TOPIC_REGISTRATION = "registration.events"
TOPIC_SEAT = "seat.events"
TOPIC_PAYMENT = "payment.events"

ALL_TOPICS = (TOPIC_REGISTRATION, TOPIC_SEAT, TOPIC_PAYMENT)

Payload = TypeVar("Payload", bound=BaseModel)


class EventType(StrEnum):
    REGISTRATION_COMMITTED = "RegistrationCommitted"
    REGISTRATION_ABORTED = "RegistrationAborted"
    SEAT_AVAILABILITY_CHANGED = "SeatAvailabilityChanged"
    PAYMENT_CAPTURED = "PaymentCaptured"


class Event(BaseModel):
    """Конверт события: общие поля + payload. schema_version нужна для эволюции схем."""

    event_id: UUID = Field(default_factory=uuid4)
    event_type: str
    schema_version: int = 1
    occurred_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    producer: str
    key: str
    payload: dict[str, Any]

    def payload_as(self, model: type[Payload]) -> Payload:
        return model.model_validate(self.payload)


class RegistrationCommitted(BaseModel):
    registration_id: UUID
    student_id: int
    course_id: int
    course_code: str
    # Поле добавлено в schema_version=2; события v1 его не содержат
    amount: int | None = None


class RegistrationAborted(BaseModel):
    registration_id: UUID
    student_id: int
    course_id: int
    course_code: str
    reason: str


class SeatAvailabilityChanged(BaseModel):
    course_id: int
    course_code: str
    capacity: int
    reserved: int


class PaymentCaptured(BaseModel):
    tx_id: UUID
    student_id: int
    amount: int
    balance_after: int
