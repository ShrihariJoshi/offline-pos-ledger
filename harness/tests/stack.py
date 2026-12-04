"""System tests: they drive the running docker compose stack, never import store_edge or central."""
import asyncio
import json
import subprocess
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
from sqlalchemy import create_engine, text

from terminal_simulator.event_generator import EventGenerator

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ["docker", "compose", "-f", str(ROOT / "docker-compose.yml")]
EDGE_URL = "http://localhost:8000"
STORE_ID = "STORE-001"
DB_URL = "postgresql+psycopg://edge:edge@localhost:5433/store_edge"


def compose(*args: str) -> str:
    return subprocess.run([*COMPOSE, *args], check=True, capture_output=True, text=True).stdout


def wait_until_ready(timeout: float = 60) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"{EDGE_URL}/health/ready", timeout=2).status_code == 200:
                return
        except httpx.TransportError:
            pass
        time.sleep(0.5)
    raise TimeoutError("store-edge did not become ready")


def metrics() -> dict:
    # Read from inside the container: the host port may not route while the edge is off the wan network.
    probe = "import urllib.request; print(urllib.request.urlopen('http://localhost:8000/metrics').read().decode())"
    return json.loads(compose("exec", "-T", "store-edge", "python", "-c", probe))


def token(terminal_id: str) -> str:
    return f"dev-token-{terminal_id[-3:]}"


def events_for(terminal_id: str, count: int, seed: int | None = None) -> list[dict]:
    # A fresh seed per test keeps event ids unique across runs against the same database.
    seed = seed if seed is not None else time.time_ns()
    start = datetime.now(timezone.utc)
    return EventGenerator(STORE_ID, terminal_id, seed, start, timedelta(seconds=30)).generate(count)


def stored_ids(event_ids: list[str]) -> list[str]:
    engine = create_engine(DB_URL)
    with engine.connect() as conn:
        rows = conn.execute(
            text("SELECT event_id::text FROM events WHERE event_id::text = ANY(:ids)"), {"ids": event_ids}
        ).scalars().all()
    engine.dispose()
    return rows


def network(name: str) -> str:
    return json.loads(compose("config", "--format", "json"))["networks"][name]["name"]


def run_simulator_in_store_lan(*args: str) -> dict:
    """Runs the simulator as a container on the store LAN and returns its JSON report."""
    output = compose("run", "--rm", "--no-deps", "terminal-simulator", "python", "-m", "terminal_simulator.main", *args)
    return json.loads(output[output.index("{"):])


async def run_response_dropping_proxy(target_port: int, port: int = 8099) -> asyncio.Server:
    """Forwards each request, waits for the response, then hangs up without passing it on."""

    async def handle(client_reader: asyncio.StreamReader, client_writer: asyncio.StreamWriter) -> None:
        head = await client_reader.readuntil(b"\r\n\r\n")
        length = next(int(line.split(b":")[1]) for line in head.split(b"\r\n")
                      if line.lower().startswith(b"content-length"))
        body = await client_reader.readexactly(length)
        server_reader, server_writer = await asyncio.open_connection("localhost", target_port)
        server_writer.write(head + body)
        await server_reader.readuntil(b"\r\n\r\n")  # the server only answers after its commit
        server_writer.close()
        client_writer.close()

    return await asyncio.start_server(handle, "localhost", port)
