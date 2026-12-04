"""The event envelope shared by the store edge and the central backend."""
from datetime import datetime, timezone
from typing import Any, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_serializer, field_validator

EventType = Literal["sale", "return", "void", "giftcard_redeem", "loyalty_earn", "loyalty_burn"]


class EventEnvelope(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: UUID
    store_id: str = Field(min_length=1)
    terminal_id: str = Field(min_length=1)
    # Diagnostic only: gaps and resets are allowed, and it is never part of the identity.
    terminal_sequence: int = Field(strict=True, ge=1)
    event_type: EventType
    occurred_at: AwareDatetime
    schema_version: Literal[1]
    customer_id: str | None = None
    payload: dict[str, Any]

    @field_validator("occurred_at")
    @classmethod
    def to_utc(cls, value: datetime) -> datetime:
        return value.astimezone(timezone.utc)

    @field_serializer("occurred_at")
    def serialize_occurred_at(self, value: datetime) -> str:
        return canonical_timestamp(value)

    @field_validator("payload")
    @classmethod
    def reject_floats(cls, payload: dict) -> dict:
        if contains_float(payload):
            raise ValueError("money and quantities must be integers (minor units), not floats")
        return payload


def canonical_timestamp(value: datetime) -> str:
    """One text form per instant: UTC, microsecond precision, 'Z' suffix."""
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def contains_float(value: Any) -> bool:
    if isinstance(value, float):
        return True
    if isinstance(value, dict):
        return any(contains_float(v) for v in value.values())
    if isinstance(value, list):
        return any(contains_float(v) for v in value)
    return False
