from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

max_id = 2**63 - 1
PositiveId = Annotated[int, Field(strict=True, gt=0, le=max_id)]
ModerationStatus = Literal["pending", "completed", "failed"]


def validate_decimal_id(value: str) -> str:
    if not value.isascii() or not value.isdecimal():
        raise ValueError("id must be a positive integer")
    return value


class ItemRequest(BaseModel):
    model_config = ConfigDict(
        strict=True,
        str_strip_whitespace=True,
        extra="forbid",
    )

    seller_id: int = Field(gt=0)
    is_verified_seller: bool
    item_id: PositiveId
    name: str = Field(min_length=1)
    description: str = Field(min_length=1)
    category: int = Field(gt=0)
    images_qty: int = Field(ge=0)


class ModerationRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    item_id: PositiveId


class ModerationAccepted(BaseModel):
    task_id: int
    status: Literal["pending"] = "pending"


class ModerationResult(BaseModel):
    task_id: int
    status: ModerationStatus
    is_violation: bool | None
    error_message: str | None


class ModerationEventIds(BaseModel):
    event_id: UUID
    task_id: PositiveId
    item_id: PositiveId


class ModerationEvent(ModerationEventIds):
    created_at: AwareDatetime
