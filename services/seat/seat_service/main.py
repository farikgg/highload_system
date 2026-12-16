from seat_service.api import courses_router, tpc_router
from seat_service.core import runtime

app = runtime.create_app("Seat Service", courses_router, tpc_router)
