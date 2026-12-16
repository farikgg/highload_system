"""Имитация сбоев участника для демонстрации таймаута и отказа (только для стенда)."""

import asyncio
from enum import StrEnum

from pydantic import BaseModel, Field


class FaultMode(StrEnum):
    NORMAL = "normal"
    DECLINE = "decline"
    SILENT = "silent"


class FaultConfig(BaseModel):
    mode: FaultMode = FaultMode.NORMAL
    # Задержка ответа на PREPARE в режиме silent; больше таймаута координатора
    delay_seconds: float = Field(default=10.0, ge=0, le=120)


class FaultInjector:
    def __init__(self) -> None:
        self._config = FaultConfig()

    @property
    def config(self) -> FaultConfig:
        return self._config

    def set(self, config: FaultConfig) -> None:
        self._config = config

    async def before_prepare(self) -> None:
        if self._config.mode == FaultMode.SILENT:
            await asyncio.sleep(self._config.delay_seconds)

    @property
    def should_decline(self) -> bool:
        return self._config.mode == FaultMode.DECLINE


faults = FaultInjector()
