from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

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
