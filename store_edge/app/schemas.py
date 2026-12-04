from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator

EventType = Literal["sale", "return", "void", "giftcard_redeem", "loyalty_earn", "loyalty_burn"]


class EventEnvelope(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: UUID
    store_id: str = Field(min_length=1)
    terminal_id: str = Field(min_length=1)
    terminal_sequence: int = Field(strict=True, ge=1)
    event_type: EventType
    occurred_at: AwareDatetime
    schema_version: Literal[1]
    customer_id: str | None = None
    payload: dict[str, Any]

    @field_validator("payload")
    @classmethod
    def reject_floats(cls, payload: dict) -> dict:
        if contains_float(payload):
            raise ValueError("money and quantities must be integers (minor units), not floats")
        return payload


class Receipt(BaseModel):
    event_id: UUID
    store_id: str
    status: Literal["DURABLY_STORED"] = "DURABLY_STORED"
    delivery_status: str
    received_at: datetime
    duplicate: bool


def contains_float(value: Any) -> bool:
    if isinstance(value, float):
        return True
    if isinstance(value, dict):
        return any(contains_float(v) for v in value.values())
    if isinstance(value, list):
        return any(contains_float(v) for v in value)
    return False
