import argparse
import json
import os
from datetime import datetime
from pathlib import Path
from time import monotonic, sleep
from urllib.error import URLError
from urllib.request import Request, urlopen

import duckdb
import pyarrow as pa
from confluent_kafka import Consumer, KafkaError, KafkaException
from pyiceberg.catalog import load_catalog

if __package__:
    from .scd import make_history
else:
    from scd import make_history

TOPIC = "operations.public.accounts"
LAKE = Path(os.environ.get("LAKE_PATH", "/lake")).resolve()
RAW_SCHEMA = pa.schema([
    pa.field("kafka_offset", pa.int64(), nullable=False),
    pa.field("envelope", pa.string(), nullable=False),
])
HISTORY_SCHEMA = pa.schema([
    pa.field("account_id", pa.int32(), nullable=False),
    pa.field("owner_name", pa.string(), nullable=False),
    pa.field("status", pa.string(), nullable=False),
    pa.field("valid_from", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("valid_to", pa.timestamp("us", tz="UTC")),
    pa.field("is_current", pa.bool_(), nullable=False),
])


def catalog():
    LAKE.mkdir(parents=True, exist_ok=True)
    warehouse = (LAKE / "warehouse").as_uri()
    # PyIceberg's Arrow file adapter expects a drive path without a leading slash.
    if os.name == "nt":
        warehouse = "file://" + (LAKE / "warehouse").as_posix()
    return load_catalog(
        "lab", type="sql", uri=f"sqlite:///{(LAKE / 'catalog.db').as_posix()}",
        warehouse=warehouse,
    )


def connect_request(path, config=None):
    body = json.dumps(config).encode() if config is not None else None
    request = Request(
        f"http://connect:8083/connectors/accounts{path}", data=body,
        headers={"Content-Type": "application/json"},
        method="PUT" if config is not None else "GET",
    )
    with urlopen(request, timeout=5) as response:
        return json.load(response)


def register_connector():
    config = {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "database.hostname": "postgres",
        "database.port": "5432",
        "database.user": "lab",
        "database.password": "lab",
        "database.dbname": "operations",
        "topic.prefix": "operations",
        "topic.creation.default.replication.factor": "1",
        "topic.creation.default.partitions": "1",
        "table.include.list": "public.accounts",
        "plugin.name": "pgoutput",
        "slot.name": "lab_accounts",
        "publication.name": "lab_accounts",
        "publication.autocreate.mode": "disabled",
        "snapshot.mode": "initial",
        "skipped.operations": "t",
        "provide.transaction.metadata": "true",
        "key.converter": "org.apache.kafka.connect.json.JsonConverter",
        "key.converter.schemas.enable": "false",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "false",
    }
    for attempt in range(60):
        try:
            connect_request("/config", config)
            return
        except (URLError, TimeoutError) as error:
            print(f"Waiting for Kafka Connect ({attempt + 1}/60): {error}")
            sleep(2)
    raise RuntimeError("Could not register the PostgreSQL connector")


def collect_batch(consumer):
    messages = []
    deadline = monotonic() + 2
    while len(messages) < 500 and monotonic() < deadline:
        message = consumer.poll(max(0, deadline - monotonic()))
        if message is None:
            break
        if message.error():
            if message.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                sleep(1)
                break
            raise KafkaException(message.error())
        if message.partition() != 0:
            raise RuntimeError("The lab requires one Kafka partition")
        messages.append(message)
    return messages


def materialize(raw, history, rows):
    previous = raw.scan().to_arrow().to_pylist()
    offsets = {row["kafka_offset"] for row in previous}
    additions = [row for row in rows if row["kafka_offset"] not in offsets]
    complete_history = make_history(previous + additions)
    if additions:
        raw.append(pa.Table.from_pylist(additions, schema=RAW_SCHEMA))
    # Recompute even on replay, because the preceding history commit may have failed.
    versions = pa.Table.from_pylist(complete_history, schema=HISTORY_SCHEMA)
    if history.current_snapshot() is not None:
        history.overwrite(versions)
    elif complete_history:
        history.append(versions)
    return len(complete_history)


def run():
    lake = catalog()
    lake.create_namespace_if_not_exists("lab")
    raw = lake.create_table_if_not_exists("lab.accounts_cdc", RAW_SCHEMA)
    history = lake.create_table_if_not_exists("lab.accounts_history", HISTORY_SCHEMA)
    register_connector()
    consumer = Consumer({
        "bootstrap.servers": "kafka:9092",
        "group.id": "scd-accounts",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    consumer.subscribe([TOPIC])
    try:
        while True:
            messages = collect_batch(consumer)
            if not messages:
                continue
            rows = [
                {"kafka_offset": message.offset(), "envelope": message.value().decode()}
                for message in messages if message.value() is not None
            ]
            if rows:
                count = materialize(raw, history, rows)
                print(f"Consumed {len(rows)} CDC events, history now has {count} versions")
            partitions = consumer.commit(message=messages[-1], asynchronous=False)
            for partition in partitions:
                if partition.error:
                    raise KafkaException(partition.error)
    finally:
        consumer.close()


def query(args):
    rows = catalog().load_table("lab.accounts_history").scan().to_arrow()
    with duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")
        db.register("accounts_history", rows)
        sql = "SELECT * FROM accounts_history WHERE (? IS NULL OR account_id = ?)"
        params = [args.account, args.account]
        if args.at:
            instant = datetime.fromisoformat(args.at)
            if instant.tzinfo is None:
                raise ValueError("Specify the time zone in --at, for example Z")
            sql += " AND valid_from <= ? AND (valid_to IS NULL OR ? < valid_to)"
            params.extend([instant, instant])
        result = db.sql(sql + " ORDER BY account_id, valid_from", params=params)
        if args.json:
            names = result.columns
            print(json.dumps([dict(zip(names, row)) for row in result.fetchall()], default=str))
        else:
            result.show(max_width=140)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["run", "status", "query"], nargs="?", default="run")
    parser.add_argument("--account", type=int)
    parser.add_argument("--at")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    if args.command == "run":
        run()
    elif args.command == "status":
        print(json.dumps(connect_request("/status"), indent=2))
    else:
        query(args)
