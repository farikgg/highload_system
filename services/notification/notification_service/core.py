from notification_service import SERVICE_NAME
from notification_service.handlers import handle_event
from notification_service.models import Base
from shared.events import TOPIC_PAYMENT, TOPIC_REGISTRATION
from shared.runtime import ServiceRuntime

runtime = ServiceRuntime(
    name=SERVICE_NAME,
    metadata=Base.metadata,
    topics=(TOPIC_REGISTRATION, TOPIC_PAYMENT),
    handler=handle_event,
)
