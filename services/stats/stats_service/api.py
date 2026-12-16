from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends
from pydantic import BaseModel, ConfigDict
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from stats_service.core import runtime
from stats_service.models import CourseStats

router = APIRouter(prefix="/stats", tags=["stats"])

SessionDep = Annotated[AsyncSession, Depends(runtime.session)]


class CourseStatsRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    course_id: int
    course_code: str
    committed: int
    aborted: int
    revenue: int
    capacity: int | None
    reserved: int | None
    updated_at: datetime


@router.get("/courses", response_model=list[CourseStatsRead])
async def course_stats(session: SessionDep) -> list[CourseStats]:
    return list(await session.scalars(select(CourseStats).order_by(CourseStats.course_id)))
