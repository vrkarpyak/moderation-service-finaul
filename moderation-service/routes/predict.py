from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, HTTPException, Query, Request
from pydantic import BeforeValidator

from models.schemas import ItemRequest, max_id, validate_decimal_id
from services import prediction
from services.audit import log_prediction

router = APIRouter()


@router.post(
    "/predict",
    response_model=bool,
    responses={
        400: {"description": "invalid request"},
        404: {"description": "item closed"},
        503: {"description": "temporary unavailability"},
        500: {"description": "internal server error"},
    },
)
async def predict(item: ItemRequest, request: Request, background_tasks: BackgroundTasks) -> bool:
    result = await prediction.get_prediction(
        request.app.state.db_pool,
        request.app.state.cache,
        item.item_id,
        item,
        slots=request.app.state.model_slots,
    )
    if result is None:
        raise HTTPException(status_code=404, detail="item closed")
    background_tasks.add_task(log_prediction, item.item_id, result, "/predict")
    return result


@router.get(
    "/simple_predict",
    response_model=bool,
    responses={
        400: {"description": "invalid item_id"},
        404: {"description": "item not found"},
        503: {"description": "temporary unavailability"},
        500: {"description": "internal server error"},
    },
)
async def simple_predict(
    item_id: Annotated[int, Query(gt=0, le=max_id), BeforeValidator(validate_decimal_id)],
    request: Request,
    background_tasks: BackgroundTasks,
) -> bool:
    result = await prediction.get_prediction(
        request.app.state.db_pool,
        request.app.state.cache,
        item_id,
        slots=request.app.state.model_slots,
    )
    if result is None:
        raise HTTPException(status_code=404, detail="item not found")
    background_tasks.add_task(log_prediction, item_id, result, "/simple_predict")
    return result
