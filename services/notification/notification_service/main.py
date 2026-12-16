from notification_service.api import router
from notification_service.core import runtime

app = runtime.create_app("Notification Service", router)
