from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel


class Receipt(BaseModel):
    event_id: UUID
    store_id: str
    status: Literal["DURABLY_STORED"] = "DURABLY_STORED"
    delivery_status: str
    received_at: datetime
    duplicate: bool
