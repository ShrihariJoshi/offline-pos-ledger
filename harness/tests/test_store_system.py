import asyncio
import json
import subprocess
import time

import httpx
import pytest

from harness.tests.stack import (
    EDGE_URL, STORE_ID, compose, events_for, metrics, network, run_simulator_in_store_lan, stored_ids, token,
    wait_until_ready,
)
from terminal_simulator.event_client import AMBIGUOUS, FAILED, STORED, EventClient
from terminal_simulator.terminal import Terminal

TERMINALS = [f"POS-{n:03}" for n in range(1, 9)]


@pytest.fixture(scope="module", autouse=True)
def stack():
    compose("build", "store-edge", "terminal-simulator")
    compose("up", "-d", "store-postgres", "store-edge", "central-placeholder")
    wait_until_ready()


async def submit_from_all_terminals(streams: dict[str, list[dict]], timeout: float = 10,
                                    max_attempts: int = 3) -> list:
    async with httpx.AsyncClient(base_url=EDGE_URL, timeout=timeout) as http:
        terminals = [Terminal(t, STORE_ID, EventClient(http, token(t), max_attempts), rate=0) for t in streams]
        results = await asyncio.gather(*(t.run(streams[t.terminal_id]) for t in terminals))
    return [s for terminal_results in results for s in terminal_results]


def test_every_acknowledgement_from_eight_terminals_is_stored():
    streams = {t: events_for(t, 50) for t in TERMINALS}

    submissions = asyncio.run(submit_from_all_terminals(streams))

    acked = [s.event_id for s in submissions if s.outcome == STORED]
    assert len(acked) == 8 * 50
    assert sorted(stored_ids(acked)) == sorted(acked)


def test_concurrent_copies_of_one_event_store_it_once():
    event = events_for("POS-004", 1)[0]
    streams = {"POS-004": [event]}

    async def send_copies():
        return await asyncio.gather(*(submit_from_all_terminals(streams) for _ in range(16)))

    statuses = sorted(batch[0].status for batch in asyncio.run(send_copies()))

    assert statuses == [200] * 15 + [201]
    assert stored_ids([event["event_id"]]) == [event["event_id"]]


def test_events_survive_restart_of_edge_and_database():
    events = events_for("POS-005", 30)
    asyncio.run(submit_from_all_terminals({"POS-005": events}))

    compose("restart", "store-postgres", "store-edge")
    wait_until_ready()

    assert len(stored_ids([e["event_id"] for e in events])) == 30


def test_killing_the_server_mid_stream_loses_and_duplicates_nothing():
    events = events_for("POS-006", 2000)

    async def submit_while_killing():
        upload = asyncio.create_task(submit_from_all_terminals({"POS-006": events}, max_attempts=1))
        await asyncio.sleep(1)
        await asyncio.to_thread(compose, "kill", "-s", "SIGKILL", "store-edge")
        return await upload

    first = asyncio.run(submit_while_killing())
    acked = {s.event_id for s in first if s.outcome == STORED}
    assert 0 < len(acked) < len(events)
    assert len(stored_ids(list(acked))) == len(acked)

    compose("up", "-d", "store-edge")
    wait_until_ready()
    retry = asyncio.run(submit_from_all_terminals({"POS-006": events}))

    assert all(s.outcome == STORED for s in retry)
    # Acked events come back as duplicates. So can unacked ones that committed just before the kill.
    assert all(s.status == 200 for s in retry if s.event_id in acked)
    assert len(stored_ids([e["event_id"] for e in events])) == len(events)


def can_reach_central() -> bool:
    probe = "import urllib.request; urllib.request.urlopen('http://central-placeholder:8080', timeout=2)"
    try:
        compose("exec", "-T", "store-edge", "python", "-c", probe)
        return True
    except subprocess.CalledProcessError:
        return False


def test_six_hour_wan_outage_keeps_local_ingestion_running():
    edge = compose("ps", "-q", "store-edge").strip()
    wan = network("wan")
    pending_before = metrics()["pending_central_events"]
    assert can_reach_central()

    subprocess.run(["docker", "network", "disconnect", wan, edge], check=True)
    try:
        assert not can_reach_central()
        # 8 terminals x 720 events, one every 30 simulated seconds = 6 hours of trading, sent unthrottled.
        report = run_simulator_in_store_lan(
            "--seed", str(time.time_ns()),
            "--events-per-terminal", "720", "--interval-seconds", "30", "--rate", "0",
            "--retry-rate", "0.05", "--late-rate", "0.05", "--shuffle-window", "4", "--dependents-first",
        )
        assert report["outcomes"] == {STORED: report["requests"]}
        assert report["statuses"]["201"] == report["unique_events"] == 8 * 720
        pending_during = metrics()["pending_central_events"]
        assert pending_during - pending_before == 8 * 720
    finally:
        subprocess.run(["docker", "network", "connect", wan, edge], check=True)

    assert can_reach_central()
    assert metrics()["pending_central_events"] == pending_during


def test_request_timeout_is_ambiguous_and_a_retry_stores_it_once():
    event = events_for("POS-007", 1)[0]

    compose("pause", "store-edge")
    try:
        [first] = asyncio.run(submit_from_all_terminals({"POS-007": [event]}, timeout=1, max_attempts=1))
    finally:
        compose("unpause", "store-edge")
    [retry] = asyncio.run(submit_from_all_terminals({"POS-007": [event]}))

    assert first.outcome == AMBIGUOUS
    assert retry.outcome == STORED
    assert stored_ids([event["event_id"]]) == [event["event_id"]]


SUBMIT_FROM_CONTAINER = """
import asyncio, json, sys, httpx
from terminal_simulator.event_client import EventClient

async def submit():
    async with httpx.AsyncClient(base_url="http://store-edge:8000", timeout=3) as http:
        print((await EventClient(http, sys.argv[2], max_attempts=1).submit(json.loads(sys.argv[1]))).outcome)

asyncio.run(submit())
"""


def test_terminal_cut_off_from_the_lan_is_told_its_event_failed():
    container = "lan-test-terminal"
    lan = network("store-lan")
    lost, later = events_for("POS-008", 2)

    def submit(event: dict) -> str:
        return subprocess.run(
            ["docker", "exec", container, "python", "-c", SUBMIT_FROM_CONTAINER, json.dumps(event), token("POS-008")],
            check=True, capture_output=True, text=True,
        ).stdout.strip()

    compose("run", "-d", "--no-deps", "--name", container, "terminal-simulator", "sleep", "300")
    try:
        subprocess.run(["docker", "network", "disconnect", lan, container], check=True)
        assert submit(lost) == FAILED
        subprocess.run(["docker", "network", "connect", lan, container], check=True)
        assert submit(later) == STORED
    finally:
        subprocess.run(["docker", "rm", "-f", container], capture_output=True)

    assert stored_ids([lost["event_id"], later["event_id"]]) == [later["event_id"]]
