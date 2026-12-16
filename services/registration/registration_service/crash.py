"""Аварийное завершение координатора в заданной точке протокола (только для демонстрации recovery)."""

import logging
import os
from collections.abc import Callable
from enum import StrEnum

log = logging.getLogger(__name__)


class CrashPoint(StrEnum):
    # Голоса собраны, решение ещё не записано: после рестарта — presumed abort
    AFTER_VOTES = "after_votes"
    # Решение записано, участники о нём не знают: после рестарта — повторная рассылка
    AFTER_DECISION = "after_decision"


def _hard_exit() -> None:
    os._exit(1)


class CrashInjector:
    def __init__(self, exit_fn: Callable[[], None] = _hard_exit) -> None:
        self._armed: CrashPoint | None = None
        self._exit_fn = exit_fn

    @property
    def armed(self) -> CrashPoint | None:
        return self._armed

    def arm(self, point: CrashPoint | None) -> None:
        self._armed = point

    def hit(self, point: CrashPoint) -> None:
        if self._armed == point:
            self._armed = None
            log.critical("simulated coordinator crash at %s", point)
            self._exit_fn()


crash = CrashInjector()
