import logging

from sqlalchemy.ext.asyncio import AsyncSession

from notification_service.models import Notification
from shared.events import Event, EventType, PaymentCaptured, RegistrationAborted, RegistrationCommitted

log = logging.getLogger(__name__)


def _message(event: Event) -> tuple[int, str] | None:
    match event.event_type:
        case EventType.REGISTRATION_COMMITTED:
            data = event.payload_as(RegistrationCommitted)
            return data.student_id, f"You are registered for {data.course_code}."
        case EventType.REGISTRATION_ABORTED:
            data = event.payload_as(RegistrationAborted)
            return data.student_id, f"Registration for {data.course_code} failed: {data.reason}."
        case EventType.PAYMENT_CAPTURED:
            data = event.payload_as(PaymentCaptured)
            return data.student_id, f"Charged {data.amount} KZT. Balance: {data.balance_after} KZT."
    return None


async def handle_event(session: AsyncSession, event: Event) -> None:
    # Неизвестные типы игнорируем — новые события не ломают старого консьюмера
    result = _message(event)
    if result is None:
        return
    student_id, text = result
    session.add(Notification(event_id=event.event_id, student_id=student_id, channel="email", message=text))
    log.info("notify student %s: %s", student_id, text)
