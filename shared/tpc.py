"""Контракт 2PC между координатором и участниками (HTTP + JSON)."""

from enum import StrEnum
from uuid import UUID

from pydantic import BaseModel


class Vote(StrEnum):
    YES = "YES"
    NO = "NO"


class PrepareRequest(BaseModel):
    tx_id: UUID
    student_id: int
    course_id: int
    amount: int


class VoteResponse(BaseModel):
    tx_id: UUID
    vote: Vote
    reason: str | None = None


class DecisionRequest(BaseModel):
    tx_id: UUID


class AckResponse(BaseModel):
    tx_id: UUID
    status: str


class Decision(StrEnum):
    COMMIT = "COMMIT"
    ABORT = "ABORT"
    # Координатор ещё собирает голоса — участник продолжает ждать
    PENDING = "PENDING"


class DecisionResponse(BaseModel):
    tx_id: UUID
    decision: Decision
