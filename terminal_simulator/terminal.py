import asyncio
from collections import Counter
from dataclasses import dataclass, field

from terminal_simulator.event_client import EventClient, Submission


@dataclass
class Terminal:
    terminal_id: str
    store_id: str
    client: EventClient
    rate: float  # events per second, 0 for as fast as possible
    outcomes: Counter = field(default_factory=Counter)

    async def run(self, events: list[dict]) -> list[Submission]:
        submissions = []
        for event in events:
            submission = await self.client.submit(event)
            self.outcomes[submission.outcome] += 1
            submissions.append(submission)
            if self.rate:
                await asyncio.sleep(1 / self.rate)
        return submissions
