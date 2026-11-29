"""Demonstrate CDC on account 101 and verify its history."""

import argparse
import json
import subprocess
from datetime import datetime, timedelta
from pathlib import Path
from time import monotonic, sleep

from pipeline.scd import make_history

ROOT = Path(__file__).resolve().parent


def compose(*args):
    return subprocess.check_output(
        ["docker", "compose", *args], cwd=ROOT, text=True, encoding="utf-8",
    ).strip()


def wait_for(description, check):
    deadline = monotonic() + 180
    while monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except subprocess.CalledProcessError:
            pass
        sleep(2)
    raise RuntimeError(f"Timed out waiting for {description}")


def query(*args):
    return json.loads(compose(
        "exec", "-T", "worker", "python", "pipeline.py", "query",
        "--account", "101", "--json", *args,
    ))


def states(rows):
    return [(row["owner_name"], row["status"]) for row in rows]


def expect(expected):
    rows = query()
    return rows if states(rows) == expected else None


def update(statement):
    compose("exec", "-T", "postgres", "psql", "-v", "ON_ERROR_STOP=1",
            "-U", "lab", "-d", "operations", "-c", statement)


def main():
    initial = [("Anna", "ACTIVE")]
    transferred = initial + [("Maria", "ACTIVE")]
    blocked = transferred + [("Maria", "BLOCKED")]
    history = wait_for("account 101 in Iceberg", query)
    if states(history) not in (initial, transferred, blocked):
        raise RuntimeError("Account 101 has unexpected history. Use a separate Compose project.")
    if states(history) == initial:
        update("UPDATE public.accounts SET owner_name = 'Maria' "
               "WHERE id = 101 AND owner_name = 'Anna' AND status = 'ACTIVE'")
        history = wait_for("owner transfer from PostgreSQL WAL", lambda: expect(transferred))
    if states(history) == transferred:
        update("UPDATE public.accounts SET status = 'BLOCKED' "
               "WHERE id = 101 AND owner_name = 'Maria' AND status = 'ACTIVE'")
        history = wait_for("status change from PostgreSQL WAL", lambda: expect(blocked))

    boundary = datetime.fromisoformat(history[2]["valid_from"])
    before = (boundary - timedelta(microseconds=1)).isoformat()
    at = boundary.isoformat()
    if states(query("--at", before)) != [("Maria", "ACTIVE")]:
        raise RuntimeError("The old version must be visible before the boundary")
    if states(query("--at", at)) != [("Maria", "BLOCKED")]:
        raise RuntimeError("The new version must be visible at the boundary")
    print(json.dumps(history, indent=2, ensure_ascii=False))
    print("PASS: initial snapshot, two WAL updates, and both as-of checks")


def preview():
    changes = [
        ("r", "Anna", "ACTIVE"),
        ("u", "Maria", "ACTIVE"),
        ("u", "Maria", "BLOCKED"),
    ]
    rows = []
    for offset, (op, owner, status) in enumerate(changes):
        event = {
            "op": op,
            "after": {"id": 101, "owner_name": owner, "status": status},
            "source": {"ts_ms": 1760000000000 + offset * 1000},
            "transaction": {"id": str(offset), "total_order": 1},
        }
        rows.append({"kafka_offset": offset, "envelope": json.dumps(event)})

    print("OFFLINE PREVIEW: sample CDC events, no Docker services.")
    print(json.dumps(make_history(rows), indent=2, default=str))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--preview", action="store_true")
    if parser.parse_args().preview:
        preview()
    else:
        main()
