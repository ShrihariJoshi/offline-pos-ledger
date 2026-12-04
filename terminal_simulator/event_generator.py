import random
import uuid
from datetime import datetime, timedelta

# Relative frequency of each event type at a grocery till.
EVENT_WEIGHTS = {
    "sale": 60,
    "return": 8,
    "void": 5,
    "giftcard_redeem": 9,
    "loyalty_earn": 12,
    "loyalty_burn": 6,
}
CUSTOMERS = [f"cust-{n:04}" for n in range(200)]
VOUCHERS = [f"gc-{n:04}" for n in range(40)]


class EventGenerator:
    """Creates one terminal's events in the order the terminal would record them."""

    def __init__(self, store_id: str, terminal_id: str, seed: int, start: datetime, interval: timedelta):
        self.store_id = store_id
        self.terminal_id = terminal_id
        self.rng = random.Random(f"{seed}:{terminal_id}")
        self.sequence = 0
        self.clock = start
        self.interval = interval
        self.sales: list[tuple[str, int]] = []

    def generate(self, count: int) -> list[dict]:
        return [self.next_event() for _ in range(count)]

    def next_event(self) -> dict:
        event_type = self.rng.choices(list(EVENT_WEIGHTS), weights=EVENT_WEIGHTS.values())[0]
        if event_type in ("return", "void") and not self.sales:
            event_type = "sale"
        customer_id = self.rng.choice(CUSTOMERS) if event_type.startswith("loyalty") or self.rng.random() < 0.3 else None
        payload = self.payload(event_type, customer_id)

        self.sequence += 1
        self.clock += self.interval
        event_id = str(uuid.UUID(int=self.rng.getrandbits(128), version=4))
        if event_type == "sale":
            self.sales.append((event_id, payload["total_minor"]))
        return {
            "event_id": event_id,
            "store_id": self.store_id,
            "terminal_id": self.terminal_id,
            "terminal_sequence": self.sequence,
            "event_type": event_type,
            "occurred_at": self.clock.isoformat(),
            "schema_version": 1,
            "customer_id": customer_id,
            "payload": payload,
        }

    def payload(self, event_type: str, customer_id: str | None) -> dict:
        rng = self.rng
        if event_type == "sale":
            lines = [
                {"sku": f"sku-{rng.randrange(5000):04}", "quantity": rng.randint(1, 4),
                 "unit_price_minor": rng.randrange(500, 50000, 5)}
                for _ in range(rng.randint(1, 6))
            ]
            total = sum(line["quantity"] * line["unit_price_minor"] for line in lines)
            return {"currency": "INR", "lines": lines, "total_minor": total}
        if event_type == "return":
            sale_id, total = rng.choice(self.sales)
            return {"sale_id": sale_id, "amount_minor": rng.randint(1, total), "reason": "customer_return"}
        if event_type == "void":
            return {"sale_id": self.sales[-1][0], "reason": "cashier_cancel"}
        if event_type == "giftcard_redeem":
            return {"voucher_id": rng.choice(VOUCHERS), "amount_minor": rng.randrange(1000, 200000, 100)}
        if event_type == "loyalty_earn":
            return {"account_id": customer_id, "points": rng.randint(1, 500)}
        return {"account_id": customer_id, "points": rng.randint(1, 300)}
