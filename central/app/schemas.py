from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from app.config import MAX_BATCH_EVENTS
from event_contract.envelope import EventEnvelope


class EventBatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    batch_id: UUID
    store_id: str = Field(min_length=1)
    events: list[EventEnvelope] = Field(min_length=1, max_length=MAX_BATCH_EVENTS)

    @model_validator(mode="after")
    def events_belong_to_the_batch_store(self) -> "EventBatch":
        foreign = {str(e.event_id) for e in self.events if e.store_id != self.store_id}
        if foreign:
            raise ValueError(f"events from another store: {sorted(foreign)}")
        return self


class BatchReceipt(BaseModel):
    batch_id: UUID
    store_id: str
    status: Literal["COMMITTED"] = "COMMITTED"
    event_count: int
    batch_fingerprint: str
    new_events: int
    duplicate_events: int
    received_at: datetime
    batch_retry: bool
    replica: str


Currency = Annotated[str, Field(pattern="^[A-Z]{3}$")]
Minor = Annotated[int, Field(strict=True, gt=0)]


class GiftCardCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    gift_card_id: str = Field(min_length=1)
    currency: Currency
    overspend_limit_minor: int = Field(strict=True, ge=0)


class FundingLotIssue(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source_ref: str = Field(min_length=1)
    source: Literal["PURCHASE", "PROMOTION", "REFUND"]
    amount_minor: Minor
    currency: Currency
    status: Literal["PENDING", "AVAILABLE"] = "AVAILABLE"
    beneficiary_user_ref: str | None = Field(default=None, min_length=1)
    effective_at: AwareDatetime | None = None
    expires_at: AwareDatetime | None = None


class LotStatusChange(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: Literal["AVAILABLE", "HELD", "DISPUTED", "REVERSED"]


class PermitRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    amount_minor: Minor
    user_ref: str | None = Field(default=None, min_length=1)


class OnlineRedemption(BaseModel):
    model_config = ConfigDict(extra="forbid")

    redemption_id: UUID
    user_ref: str | None = Field(default=None, min_length=1)  # verified by the checkout before it gets here
    bill_id: str = Field(min_length=1)
    bill_amount_minor: Minor
    amount_minor: Minor
    currency: Currency
