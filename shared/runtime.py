import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager

from aiokafka import AIOKafkaProducer
from fastapi import APIRouter, FastAPI
from sqlalchemy import MetaData
from sqlalchemy.ext.asyncio import AsyncSession

from shared.config import Settings
from shared.db import init_schema, make_engine, make_sessionmaker
from shared.kafka import Handler, consume_forever, make_producer, start_with_retry
from shared.outbox import relay_forever

log = logging.getLogger(__name__)

StartupHook = Callable[[AsyncSession], Awaitable[None]]
BackgroundJob = Callable[[], Awaitable[None]]
ShutdownHook = Callable[[], Awaitable[None]]


def _log_task_failure(task: asyncio.Task) -> None:
    if not task.cancelled() and task.exception() is not None:
        log.error("background task %s crashed", task.get_name(), exc_info=task.exception())


class ServiceRuntime:
    """Каркас сервиса: БД, outbox relay (если публикует), консьюмер (если подписан), фоновые задачи."""

    def __init__(
        self,
        *,
        name: str,
        metadata: MetaData,
        produces: bool = False,
        topics: Sequence[str] = (),
        handler: Handler | None = None,
        on_startup: StartupHook | None = None,
    ) -> None:
        if topics and handler is None:
            raise ValueError("handler is required when topics are set")
        self.name = name
        self.settings = Settings()
        self.metadata = metadata
        self.produces = produces
        self.topics = list(topics)
        self.handler = handler
        self.on_startup = on_startup
        self.engine = make_engine(self.settings.database_url)
        self.sessionmaker = make_sessionmaker(self.engine)
        self._background: list[BackgroundJob] = []
        self._shutdown: list[ShutdownHook] = []
        logging.basicConfig(
            level=self.settings.log_level,
            format=f"%(asctime)s {name} %(levelname)s %(name)s: %(message)s",
        )

    def add_background(self, job: BackgroundJob) -> None:
        self._background.append(job)

    def add_shutdown(self, hook: ShutdownHook) -> None:
        self._shutdown.append(hook)

    async def session(self) -> AsyncIterator[AsyncSession]:
        async with self.sessionmaker() as session:
            yield session

    @asynccontextmanager
    async def lifespan(self, _: FastAPI) -> AsyncIterator[None]:
        await init_schema(self.engine, self.metadata, with_outbox=self.produces, with_inbox=bool(self.topics))
        if self.on_startup is not None:
            async with self.sessionmaker() as session, session.begin():
                await self.on_startup(session)

        producer: AIOKafkaProducer | None = None
        tasks: list[asyncio.Task] = []
        servers = self.settings.kafka_bootstrap_servers

        if self.produces:
            producer = await start_with_retry(lambda: make_producer(servers, self.name), f"{self.name} producer")
            tasks.append(asyncio.create_task(relay_forever(self.sessionmaker, producer), name="outbox-relay"))
        if self.topics and self.handler is not None:
            tasks.append(
                asyncio.create_task(
                    consume_forever(servers, self.name, self.topics, self.sessionmaker, self.handler),
                    name="consumer",
                )
            )
        for index, job in enumerate(self._background):
            tasks.append(asyncio.create_task(job(), name=f"background-{index}"))
        for task in tasks:
            task.add_done_callback(_log_task_failure)

        try:
            yield
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if producer is not None:
                await producer.stop()
            for hook in self._shutdown:
                await hook()
            await self.engine.dispose()

    def create_app(self, title: str, *routers: APIRouter) -> FastAPI:
        app = FastAPI(title=title, lifespan=self.lifespan)
        for router in routers:
            app.include_router(router)

        @app.get("/health", tags=["health"])
        async def health() -> dict[str, str]:
            return {"status": "ok", "service": self.name}

        return app
