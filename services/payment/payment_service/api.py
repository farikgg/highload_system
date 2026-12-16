from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, ConfigDict
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from payment_service import participant
from payment_service.core import runtime
from payment_service.faults import FaultConfig, faults
from payment_service.models import PaymentHold, Wallet
from shared.errors import ProtocolError
from shared.tpc import AckResponse, DecisionRequest, PrepareRequest, VoteResponse

wallets_router = APIRouter(prefix="/wallets", tags=["wallets"])
tpc_router = APIRouter(prefix="/tpc", tags=["2pc participant"])
admin_router = APIRouter(prefix="/admin", tags=["fault injection"])

SessionDep = Annotated[AsyncSession, Depends(runtime.session)]


class WalletRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    student_id: int
    owner_name: str
    balance: int
    held: int
    available: int


class HoldRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    tx_id: UUID
    student_id: int | None
    amount: int | None
    status: str
    updated_at: datetime


@wallets_router.get("/holds", response_model=list[HoldRead])
async def list_holds(session: SessionDep) -> list[PaymentHold]:
    return list(await session.scalars(select(PaymentHold).order_by(PaymentHold.updated_at.desc()).limit(100)))


@wallets_router.get("/{student_id}", response_model=WalletRead)
async def get_wallet(student_id: int, session: SessionDep) -> Wallet:
    wallet = await session.get(Wallet, student_id)
    if wallet is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Wallet not found")
    return wallet


@tpc_router.post("/prepare", response_model=VoteResponse)
async def prepare(body: PrepareRequest, session: SessionDep) -> VoteResponse:
    # Задержка — до транзакции, чтобы «молчащий» участник не держал блокировки
    await faults.before_prepare()
    async with session.begin():
        return await participant.prepare(session, body, decline=faults.should_decline)


@tpc_router.post("/commit", response_model=AckResponse)
async def commit(body: DecisionRequest, session: SessionDep) -> AckResponse:
    try:
        async with session.begin():
            return await participant.commit(session, body.tx_id)
    except ProtocolError as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc


@tpc_router.post("/abort", response_model=AckResponse)
async def abort(body: DecisionRequest, session: SessionDep) -> AckResponse:
    try:
        async with session.begin():
            return await participant.abort(session, body.tx_id)
    except ProtocolError as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc


@admin_router.get("/faults", response_model=FaultConfig)
async def get_faults() -> FaultConfig:
    return faults.config


@admin_router.put("/faults", response_model=FaultConfig)
async def set_faults(body: FaultConfig) -> FaultConfig:
    faults.set(body)
    return faults.config
