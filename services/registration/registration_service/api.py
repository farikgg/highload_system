from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from registration_service.clients import CatalogUnavailable
from registration_service.coordinator import CourseNotFound
from registration_service.core import coordinator, runtime
from registration_service.crash import CrashPoint, crash
from registration_service.models import Registration, RegistrationStatus, TxLog
from shared.tpc import DecisionResponse

registrations_router = APIRouter(prefix="/registrations", tags=["registrations"])
tpc_router = APIRouter(prefix="/tpc", tags=["2pc coordinator"])
admin_router = APIRouter(prefix="/admin", tags=["fault injection"])

SessionDep = Annotated[AsyncSession, Depends(runtime.session)]


class RegistrationCreate(BaseModel):
    student_id: int = Field(gt=0)
    course_id: int = Field(gt=0)


class RegistrationRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    student_id: int
    course_id: int
    course_code: str
    amount: int
    status: str
    reason: str | None
    created_at: datetime
    updated_at: datetime


class TxLogRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    tx_id: UUID
    course_id: int
    student_id: int
    state: str
    reason: str | None
    seat_acked: bool
    payment_acked: bool
    created_at: datetime
    decided_at: datetime | None
    completed_at: datetime | None


class CrashConfig(BaseModel):
    point: CrashPoint | None = None


@registrations_router.post(
    "",
    response_model=RegistrationRead,
    status_code=status.HTTP_201_CREATED,
    responses={409: {"model": RegistrationRead, "description": "Transaction aborted"}},
)
async def register(body: RegistrationCreate, response: Response) -> Registration:
    try:
        registration = await coordinator.register(body.student_id, body.course_id)
    except CourseNotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Course not found") from exc
    except CatalogUnavailable as exc:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "Course catalog unavailable") from exc
    if registration.status == RegistrationStatus.ABORTED:
        response.status_code = status.HTTP_409_CONFLICT
    return registration


@registrations_router.get("", response_model=list[RegistrationRead])
async def list_registrations(
    session: SessionDep,
    course_id: int | None = None,
    student_id: int | None = None,
    reg_status: Annotated[RegistrationStatus | None, Query(alias="status")] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
) -> list[Registration]:
    # С course_id планировщик читает одну партицию (partition pruning), без него — все
    query = select(Registration).order_by(Registration.created_at.desc()).limit(limit)
    if course_id is not None:
        query = query.where(Registration.course_id == course_id)
    if student_id is not None:
        query = query.where(Registration.student_id == student_id)
    if reg_status is not None:
        query = query.where(Registration.status == reg_status)
    return list(await session.scalars(query))


@registrations_router.get("/{registration_id}", response_model=RegistrationRead)
async def get_registration(registration_id: UUID, session: SessionDep) -> Registration:
    # course_id берём из журнала, чтобы обратиться к одной партиции по полному PK
    course_id = await session.scalar(select(TxLog.course_id).where(TxLog.tx_id == registration_id))
    registration = None if course_id is None else await session.get(Registration, (course_id, registration_id))
    if registration is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Registration not found")
    return registration


@tpc_router.get("/log", response_model=list[TxLogRead])
async def coordinator_log(session: SessionDep, limit: Annotated[int, Query(ge=1, le=500)] = 50) -> list[TxLog]:
    return list(await session.scalars(select(TxLog).order_by(TxLog.created_at.desc()).limit(limit)))


@tpc_router.get("/decisions/{tx_id}", response_model=DecisionResponse)
async def decision(tx_id: UUID) -> DecisionResponse:
    return DecisionResponse(tx_id=tx_id, decision=await coordinator.decision_for(tx_id))


@admin_router.get("/crash", response_model=CrashConfig)
async def get_crash() -> CrashConfig:
    return CrashConfig(point=crash.armed)


@admin_router.put("/crash", response_model=CrashConfig)
async def arm_crash(body: CrashConfig) -> CrashConfig:
    crash.arm(body.point)
    return CrashConfig(point=crash.armed)
