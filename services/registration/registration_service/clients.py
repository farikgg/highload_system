"""HTTP-клиенты к участникам 2PC и каталогу курсов."""

import logging
from uuid import UUID

import httpx
from pydantic import BaseModel, ValidationError

from shared.tpc import AckResponse, DecisionRequest, PrepareRequest, Vote, VoteResponse

log = logging.getLogger(__name__)


class CatalogUnavailable(Exception):
    pass


class CourseInfo(BaseModel):
    id: int
    code: str
    title: str
    price: int
    capacity: int
    reserved: int


class ParticipantClient:
    def __init__(self, name: str, http: httpx.AsyncClient, prepare_timeout: float) -> None:
        self.name = name
        self._http = http
        self._prepare_timeout = prepare_timeout

    async def prepare(self, request: PrepareRequest) -> VoteResponse:
        """Любое отсутствие ответа за таймаут или ошибка = голос NO."""
        try:
            response = await self._http.post(
                "/tpc/prepare", json=request.model_dump(mode="json"), timeout=self._prepare_timeout
            )
            response.raise_for_status()
            return VoteResponse.model_validate(response.json())
        except httpx.TimeoutException:
            reason = f"{self.name}: no vote within {self._prepare_timeout:g}s (timeout)"
        except httpx.HTTPStatusError as exc:
            reason = f"{self.name}: HTTP {exc.response.status_code}"
        except httpx.HTTPError as exc:
            reason = f"{self.name}: unreachable ({exc.__class__.__name__})"
        except ValidationError:
            reason = f"{self.name}: malformed vote"
        log.warning("tx %s: %s", request.tx_id, reason)
        return VoteResponse(tx_id=request.tx_id, vote=Vote.NO, reason=reason)

    async def send_decision(self, tx_id: UUID, commit: bool) -> bool:
        """True — участник подтвердил решение; False — повторим позже."""
        path = "/tpc/commit" if commit else "/tpc/abort"
        try:
            response = await self._http.post(path, json=DecisionRequest(tx_id=tx_id).model_dump(mode="json"))
            response.raise_for_status()
            AckResponse.model_validate(response.json())
            return True
        except httpx.HTTPStatusError as exc:
            log.error("tx %s: %s rejected %s: %s", tx_id, self.name, path, exc.response.text)
        except (httpx.HTTPError, ValidationError) as exc:
            log.warning("tx %s: %s did not ack %s: %s", tx_id, self.name, path, exc)
        return False


class CatalogClient:
    def __init__(self, http: httpx.AsyncClient) -> None:
        self._http = http

    async def get_course(self, course_id: int) -> CourseInfo | None:
        try:
            response = await self._http.get(f"/courses/{course_id}")
            if response.status_code == httpx.codes.NOT_FOUND:
                return None
            response.raise_for_status()
            return CourseInfo.model_validate(response.json())
        except (httpx.HTTPError, ValidationError) as exc:
            raise CatalogUnavailable(str(exc)) from exc
