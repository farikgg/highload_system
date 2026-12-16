from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, ConfigDict
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from notification_service.core import runtime
from notification_service.models import Notification

router = APIRouter(prefix="/notifications", tags=["notifications"])

SessionDep = Annotated[AsyncSession, Depends(runtime.session)]


class NotificationRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    student_id: int
    channel: str
    message: str
    created_at: datetime


@router.get("", response_model=list[NotificationRead])
async def list_notifications(
    session: SessionDep,
    student_id: int | None = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 50,
) -> list[Notification]:
    query = select(Notification).order_by(Notification.id.desc()).limit(limit)
    if student_id is not None:
        query = query.where(Notification.student_id == student_id)
    return list(await session.scalars(query))
