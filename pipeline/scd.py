import json
from collections import defaultdict
from datetime import datetime, timedelta, timezone

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def make_history(raw_rows):
    events = defaultdict(list)
    seen = set()
    for row in sorted(raw_rows, key=lambda item: item["kafka_offset"]):
        event = json.loads(row["envelope"])
        operation = event["op"]
        account = event["before"] if operation == "d" else event["after"]
        account_id = account["id"]
        transaction = event.get("transaction")
        # A retried WAL event can arrive at a different Kafka offset.
        identity = (
            ("snapshot", account_id)
            if operation == "r" else (transaction["id"], transaction["total_order"])
        )
        if identity in seen:
            continue
        seen.add(identity)

        source = event["source"]
        micros = int(source.get("ts_us") or int(source["ts_ms"]) * 1000)
        timestamp = EPOCH + timedelta(microseconds=micros)
        state = None if operation == "d" else (account["owner_name"], account["status"])
        events[account_id].append((timestamp, row["kafka_offset"], state))

    history = []
    for account_id, changes in sorted(events.items()):
        states_by_time = {timestamp: state for timestamp, _, state in sorted(changes)}
        previous_state = None
        active = None
        for timestamp, state in states_by_time.items():
            if state == previous_state:
                continue
            previous_state = state
            if active is not None:
                active.update(valid_to=timestamp, is_current=False)
                active = None
            if state is not None:
                owner, status = state
                active = {
                    "account_id": account_id, "owner_name": owner, "status": status,
                    "valid_from": timestamp, "valid_to": None, "is_current": True,
                }
                history.append(active)
    return history
