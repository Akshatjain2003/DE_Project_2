"""Register the Debezium connector and wait until it runs."""

import json
import time

import requests

from . import config


def register(timeout: float = 90) -> None:
    body = json.loads(config.CONNECTOR_FILE.read_text())
    url = f"{config.CONNECT_URL}/connectors/ledger"
    requests.put(f"{url}/config", json=body, timeout=30).raise_for_status()
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        response = requests.get(f"{url}/status", timeout=10)
        tasks = response.json().get("tasks", []) if response.ok else []
        if tasks and all(t["state"] == "RUNNING" for t in tasks):
            return
        if any(t["state"] == "FAILED" for t in tasks):
            raise RuntimeError(tasks[0]["trace"])
        time.sleep(1)
    raise TimeoutError("the connector did not start")
