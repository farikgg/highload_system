from stats_service.api import router
from stats_service.core import runtime

app = runtime.create_app("Stats Service", router)
