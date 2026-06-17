"""
Event shapes for the e-commerce stream. Producer and consumer both import
these so they don't drift apart.
"""

import json
import random
import time
import uuid
from dataclasses import dataclass, asdict
from datetime import datetime, timezone


EVENT_TYPES = ["page_view", "add_to_cart", "checkout", "payment"]

# rough weights so the stream looks realistic - lots of views, few payments
EVENT_WEIGHTS = [0.6, 0.25, 0.1, 0.05]


@dataclass
class Event:
    event_id: str
    event_type: str
    user_id: str
    session_id: str
    product_id: str
    amount: float
    ts: str

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @classmethod
    def from_json(cls, raw: str) -> "Event":
        return cls(**json.loads(raw))


def make_random_event() -> Event:
    etype = random.choices(EVENT_TYPES, weights=EVENT_WEIGHTS)[0]

    # only checkout/payment events carry a real amount
    amount = round(random.uniform(5, 500), 2) if etype in ("checkout", "payment") else 0.0

    return Event(
        event_id=str(uuid.uuid4()),
        event_type=etype,
        user_id=f"u{random.randint(1, 5000)}",
        session_id=f"s{random.randint(1, 20000)}",
        product_id=f"p{random.randint(1, 800)}",
        amount=amount,
        ts=datetime.now(timezone.utc).isoformat(),
    )
