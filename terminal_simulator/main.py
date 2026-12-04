import argparse
import asyncio
import json
import os
import random
import statistics
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx

from terminal_simulator.event_client import STORED, EventClient
from terminal_simulator.event_generator import EventGenerator
from terminal_simulator.scenarios import dependents_first, made_late, shuffled_within, with_retries
from terminal_simulator.terminal import Terminal


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Eight simulated POS terminals for one store")
    parser.add_argument("--edge-url", default=os.environ.get("EDGE_URL", "http://localhost:8000"))
    parser.add_argument("--store-id", default=os.environ.get("STORE_ID", "STORE-001"))
    parser.add_argument("--tokens", default=os.environ.get("TERMINAL_TOKENS", ""),
                        help="POS-001:token,POS-002:token,...")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--events-per-terminal", type=int, default=100)
    parser.add_argument("--rate", type=float, default=2.0, help="events per second per terminal, 0 = unthrottled")
    parser.add_argument("--start", default=None, help="occurred_at of the first event (ISO 8601); default now")
    parser.add_argument("--interval-seconds", type=float, default=30,
                        help="simulated time between two events of one terminal")
    parser.add_argument("--retry-rate", type=float, default=0.05)
    parser.add_argument("--late-rate", type=float, default=0.02)
    parser.add_argument("--shuffle-window", type=int, default=1)
    parser.add_argument("--dependents-first", action="store_true")
    parser.add_argument("--timeout", type=float, default=10, help="seconds before a request counts as ambiguous")
    parser.add_argument("--report", default=None, help="write the run configuration and results here")
    return parser.parse_args()


def delivery_stream(args: argparse.Namespace, terminal_id: str, start: datetime) -> list[dict]:
    generator = EventGenerator(args.store_id, terminal_id, args.seed, start, timedelta(seconds=args.interval_seconds))
    rng = random.Random(f"{args.seed}:{terminal_id}:delivery")
    events = made_late(generator.generate(args.events_per_terminal), rng, args.late_rate, timedelta(hours=48))
    if args.dependents_first:
        events = dependents_first(events)
    return with_retries(shuffled_within(events, rng, args.shuffle_window), rng, args.retry_rate)


def percentile(values: list[float], pct: int) -> float:
    return round(statistics.quantiles(values, n=100)[pct - 1], 2)


async def simulate(args: argparse.Namespace) -> dict:
    start = datetime.fromisoformat(args.start) if args.start else datetime.now(timezone.utc)
    tokens = dict(pair.split(":", 1) for pair in args.tokens.split(",") if pair)
    async with httpx.AsyncClient(base_url=args.edge_url, timeout=args.timeout) as http:
        terminals = [Terminal(terminal_id, args.store_id, EventClient(http, token), args.rate)
                     for terminal_id, token in tokens.items()]
        streams = [delivery_stream(args, t.terminal_id, start) for t in terminals]
        began = time.perf_counter()
        results = await asyncio.gather(*(t.run(stream) for t, stream in zip(terminals, streams)))
        elapsed = time.perf_counter() - began

    submissions = [s for terminal_results in results for s in terminal_results]
    latencies = [s.latency_ms for s in submissions if s.outcome == STORED]
    return {
        "config": {**{k: v for k, v in vars(args).items() if k != "tokens"}, "start": start.isoformat()},
        "requests": len(submissions),
        "unique_events": len({s.event_id for s in submissions}),
        "outcomes": dict(Counter(s.outcome for s in submissions)),
        "statuses": dict(Counter(str(s.status) for s in submissions)),
        "outcomes_by_terminal": {t.terminal_id: dict(t.outcomes) for t in terminals},
        "retried_requests": sum(s.attempts > 1 for s in submissions),
        "elapsed_seconds": round(elapsed, 2),
        "throughput_rps": round(len(submissions) / elapsed, 1),
        "latency_ms": {"p50": percentile(latencies, 50), "p95": percentile(latencies, 95),
                       "p99": percentile(latencies, 99)} if len(latencies) > 1 else None,
    }


def main() -> None:
    args = parse_args()
    report = asyncio.run(simulate(args))
    print(json.dumps(report, indent=2))
    if args.report:
        Path(args.report).parent.mkdir(parents=True, exist_ok=True)
        Path(args.report).write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
