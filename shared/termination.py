"""Протокол завершения у участника: «застрявшие» PREPARED-транзакции спрашивают решение у координатора.

Участник не может сам решить COMMIT или ABORT после голоса YES — в этом блокирующая природа 2PC.
Пока координатор недоступен, удержание остаётся PREPARED.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any
from uuid import UUID

import httpx
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from shared.db import utcnow
from shared.errors import ProtocolError
from shared.tpc import Decision, DecisionResponse

log = logging.getLogger(__name__)

DecisionFn = Callable[[AsyncSession, UUID], Awaitable[Any]]


async def _in_doubt(
    sessionmaker: async_sessionmaker[AsyncSession], hold_model: Any, older_than: timedelta
) -> list[UUID]:
    async with sessionmaker() as session:
        rows = await session.scalars(
            select(hold_model.tx_id).where(
                hold_model.status == "PREPARED", hold_model.updated_at < utcnow() - older_than
            )
        )
        return list(rows)


async def _resolve(
    tx_id: UUID,
    http: httpx.AsyncClient,
    sessionmaker: async_sessionmaker[AsyncSession],
    commit_fn: DecisionFn,
    abort_fn: DecisionFn,
) -> None:
    response = await http.get(f"/tpc/decisions/{tx_id}")
    response.raise_for_status()
    decision = DecisionResponse.model_validate(response.json()).decision
    if decision == Decision.PENDING:
        return
    async with sessionmaker() as session, session.begin():
        await (commit_fn if decision == Decision.COMMIT else abort_fn)(session, tx_id)
    log.info("in-doubt tx %s resolved by coordinator: %s", tx_id, decision)


async def resolve_in_doubt_forever(
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    hold_model: Any,
    commit_fn: DecisionFn,
    abort_fn: DecisionFn,
    coordinator_url: str,
    in_doubt_after: float = 15.0,
    interval: float = 5.0,
) -> None:
    older_than = timedelta(seconds=in_doubt_after)
    async with httpx.AsyncClient(base_url=coordinator_url, timeout=2.0) as http:
        while True:
            await asyncio.sleep(interval)
            try:
                tx_ids = await _in_doubt(sessionmaker, hold_model, older_than)
            except SQLAlchemyError:
                log.exception("failed to scan in-doubt transactions")
                continue
            for tx_id in tx_ids:
                try:
                    await _resolve(tx_id, http, sessionmaker, commit_fn, abort_fn)
                except httpx.HTTPError as exc:
                    log.warning("tx %s still in doubt, coordinator unreachable: %s", tx_id, exc)
                except (ValidationError, ProtocolError, SQLAlchemyError):
                    log.exception("failed to resolve in-doubt tx %s", tx_id)
