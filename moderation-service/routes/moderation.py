from typing import Annotated

from fastapi import APIRouter, HTTPException, Path, Request
from pydantic import BeforeValidator

from models.schemas import (
    ModerationAccepted,
    ModerationRequest,
    ModerationResult,
    max_id,
    validate_decimal_id,
)
from services import moderation

router = APIRouter()
errors = {
    400: {"description": "invalid identifier"},
    404: {"description": "item or task not found"},
    503: {"description": "database unavailable"},
}


@router.post("/async_predict", status_code=202, responses=errors)
async def async_predict(body: ModerationRequest, request: Request) -> ModerationAccepted:
    accepted = await moderation.submit(request.app.state.db_pool, body.item_id)
    if accepted is None:
        raise HTTPException(status_code=404, detail="item not found")
    return accepted


@router.get("/moderation_result/{task_id}", responses=errors)
async def get_moderation_result(
    task_id: Annotated[int, Path(gt=0, le=max_id), BeforeValidator(validate_decimal_id)],
    request: Request,
) -> ModerationResult:
    state = request.app.state
    result = await moderation.result(state.db_pool, state.cache, task_id)
    if result is None:
        raise HTTPException(status_code=404, detail="task not found")
    return result


@router.post("/close", status_code=204, responses=errors)
async def close(body: ModerationRequest, request: Request):
    state = request.app.state
    if not await moderation.close(state.db_pool, state.cache, body.item_id):
        raise HTTPException(status_code=404, detail="item not found")
