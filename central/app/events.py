from typing import Annotated, Literal, Union
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, Field, TypeAdapter

StrictPositiveInt = Annotated[int, Field(strict=True, gt=0)]


class BaseEvent(BaseModel):
    event_id: UUID
    store_id: str
    terminal_id: str
    terminal_seq: int
    occurred_at: AwareDatetime


class Sale(BaseEvent):
    type: Literal["sale"]
    amount_minor: StrictPositiveInt


class Return(BaseEvent):
    type: Literal["return"]
    sale_id: UUID
    amount_minor: StrictPositiveInt


class Void(BaseEvent):
    type: Literal["void"]
    sale_id: UUID


class GiftcardRedeem(BaseEvent):
    type: Literal["giftcard_redeem"]
    card_id: str
    amount_minor: StrictPositiveInt
    lease_id: UUID | None = None


class LoyaltyEarn(BaseEvent):
    type: Literal["loyalty_earn"]
    account_id: str
    points: StrictPositiveInt


class LoyaltyBurn(BaseEvent):
    type: Literal["loyalty_burn"]
    account_id: str
    points: StrictPositiveInt


Event = Annotated[
    Union[Sale, Return, Void, GiftcardRedeem, LoyaltyEarn, LoyaltyBurn],
    Field(discriminator="type"),
]
event_adapter = TypeAdapter(Event)
