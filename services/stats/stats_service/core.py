from shared.events import TOPIC_REGISTRATION, TOPIC_SEAT
from shared.runtime import ServiceRuntime
from stats_service import SERVICE_NAME
from stats_service.handlers import handle_event
from stats_service.models import Base

runtime = ServiceRuntime(
    name=SERVICE_NAME,
    metadata=Base.metadata,
    topics=(TOPIC_REGISTRATION, TOPIC_SEAT),
    handler=handle_event,
)
