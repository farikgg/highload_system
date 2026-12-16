from registration_service.api import admin_router, registrations_router, tpc_router
from registration_service.core import runtime

app = runtime.create_app("Registration Service (2PC coordinator)", registrations_router, tpc_router, admin_router)
