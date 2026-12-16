from collections.abc import AsyncIterator
from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Response, status
from pydantic import BaseModel, ConfigDict
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from seat_service import participant
from seat_service.core import READ_SOURCE, read_sessionmaker, runtime
from seat_service.models import Course, SeatHold
from shared.errors import ProtocolError
from shared.tpc import AckResponse, DecisionRequest, PrepareRequest, VoteResponse

courses_router = APIRouter(prefix="/courses", tags=["courses"])
tpc_router = APIRouter(prefix="/tpc", tags=["2pc participant"])

SessionDep = Annotated[AsyncSession, Depends(runtime.session)]


async def read_session() -> AsyncIterator[AsyncSession]:
    async with read_sessionmaker() as session:
        yield session


ReadSessionDep = Annotated[AsyncSession, Depends(read_session)]


class CourseRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    code: str
    title: str
    capacity: int
    reserved: int
    price: int


class HoldRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    tx_id: UUID
    course_id: int | None
    student_id: int | None
    status: str
    updated_at: datetime


@courses_router.get("", response_model=list[CourseRead])
async def list_courses(session: ReadSessionDep, response: Response) -> list[Course]:
    response.headers["X-Read-From"] = READ_SOURCE
    return list(await session.scalars(select(Course).order_by(Course.id)))


@courses_router.get("/holds", response_model=list[HoldRead])
async def list_holds(session: SessionDep) -> list[SeatHold]:
    return list(await session.scalars(select(SeatHold).order_by(SeatHold.updated_at.desc()).limit(100)))


@courses_router.get("/{course_id}", response_model=CourseRead)
async def get_course(course_id: int, session: ReadSessionDep, response: Response) -> Course:
    course = await session.get(Course, course_id)
    if course is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Course not found")
    response.headers["X-Read-From"] = READ_SOURCE
    return course


@tpc_router.post("/prepare", response_model=VoteResponse)
async def prepare(body: PrepareRequest, session: SessionDep) -> VoteResponse:
    async with session.begin():
        return await participant.prepare(session, body)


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
