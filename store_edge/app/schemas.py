from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class Receipt(BaseModel):
    event_id: UUID
    store_id: str
    status: Literal["DURABLY_STORED"] = "DURABLY_STORED"
    delivery_status: str
    received_at: datetime
    duplicate: bool


class SignedClaims(BaseModel):
    model_config = ConfigDict(extra="forbid")

    claims: dict
    signature: str


class TriggerRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    gift_card_id: str = Field(min_length=1)
    user_ref: str | None = Field(default=None, min_length=1)  # from the checkout's verified customer, if any
    bill_id: str = Field(min_length=1)
    bill_amount_minor: int = Field(strict=True, gt=0)
    currency: str = Field(pattern="^[A-Z]{3}$")


class RedemptionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: UUID  # chosen by the terminal, so a retry after a lost response is recognised
    terminal_sequence: int = Field(strict=True, ge=1)
    trigger: SignedClaims
    user_ref: str | None = Field(default=None, min_length=1)
    bill_id: str = Field(min_length=1)
    bill_amount_minor: int = Field(strict=True, gt=0)
    amount_minor: int = Field(strict=True, gt=0)
