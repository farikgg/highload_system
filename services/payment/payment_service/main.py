from payment_service.api import admin_router, tpc_router, wallets_router
from payment_service.core import runtime

app = runtime.create_app("Payment Service", wallets_router, tpc_router, admin_router)
