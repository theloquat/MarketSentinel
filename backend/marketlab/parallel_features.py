"""Disjoint, compiled feature-window commits. Kafka progress waits for every commit."""

from base64 import b64decode
from collections import defaultdict
from concurrent.futures import wait
from math import ceil
import os
import time

import orjson as json

from .payloads import append_columnar_fact, columnar_day, wire, window_payload
from .stream_integrity import InvalidReplayData, feature_progress


def initialize_writer():
    from .distributed import mysql

    with mysql() as connection, connection.cursor() as cursor:
        cursor.execute("SELECT 1")


def feature_count(batch):
    return batch["feature_count"] if "feature_rowbinary_v1" in batch else len(batch["features"])


def window_event_ids(batch):
    if "feature_rowbinary_v1" not in batch:
        return [f["event_id"] for f in batch["features"]]
    ids = batch["feature_ids_v1"]
    if (
        not isinstance(ids, list) or not ids or len(ids) != feature_count(batch)
        or any(not isinstance(event_id, str) or not event_id for event_id in ids)
    ):
        raise InvalidReplayData("Invalid packed feature identity list")
    return ids


def persist_windows(rid, batches, compress, direct_columnar=False):
    # Imported inside the worker so spawn starts with fresh DB connections.
    from .distributed import ch, mysql

    with mysql() as connection, connection.cursor() as cur:
        dates = tuple(batch["day"] for batch in batches)
        cur.execute(
            "SELECT r.status, w.day FROM stream_runs r "
            "LEFT JOIN feature_window_receipts w ON w.run_id=r.id AND w.day IN ("
            + ",".join(["%s"] * len(dates)) + ") WHERE r.id=%s",
            (*dates, rid),
        )
        receipts = cur.fetchall()
        if not receipts:
            raise InvalidReplayData("Unknown stream run")
        if receipts[0]["status"] == "failed_integrity":
            return
        done = {row["day"] for row in receipts}
        fresh = [batch for batch in batches if batch["day"] not in done]
        if not fresh:
            return
        if direct_columnar:
            # Confirm the append-only analytical records before committing any
            # offset receipt. Retry after an uncertain outcome uses the same IDs.
            if os.getenv("CONTEST_COLUMNAR_ROWBINARY") == "1":
                rows = bytearray()
                run_bytes = rid.encode()
                for batch in fresh:
                    if "feature_rowbinary_v1" in batch:
                        try:
                            encoded = b64decode(batch["feature_rowbinary_v1"], validate=True)
                        except (ValueError, TypeError):
                            raise InvalidReplayData("Invalid packed feature window") from None
                        if not encoded:
                            raise InvalidReplayData("Empty packed feature window")
                        rows.extend(encoded)
                        continue
                    day_bytes = columnar_day(batch["day"])
                    for f in batch["features"]:
                        append_columnar_fact(
                            rows, f["event_id"].encode(), run_bytes, day_bytes, json.dumps(f)
                        )
                ch("INSERT INTO features FORMAT RowBinary", bytes(rows))
            else:
                facts = (
                    json.dumps({
                        "id": f["event_id"], "run_id": rid, "day": batch["day"],
                        "payload": json.dumps(f).decode(),
                    })
                    for batch in fresh
                    for f in batch["features"]
                )
                ch("INSERT INTO features FORMAT JSONEachRow", b"\n".join(facts))
            windows = [
                (
                    rid,
                    batch["day"],
                    wire(
                        {
                            **{
                                key: value
                                for key, value in batch.items()
                                if key not in ("features", "feature_ids_v1", "feature_rowbinary_v1")
                            },
                            "feature_count": feature_count(batch),
                            "feature_store": "clickhouse",
                        }
                    ),
                )
                for batch in fresh
            ]
        else:
            windows = [
                (rid, batch["day"], window_payload(batch, {}, compress=compress))
                for batch in fresh
            ]
        cur.executemany(
            "INSERT INTO day_features VALUES(%s,%s,%s)",
            windows,
        )
        cur.executemany(
            "INSERT INTO feature_window_receipts VALUES(%s,%s,%s)",
            [(rid, batch["day"], feature_count(batch)) for batch in fresh],
        )
        if not direct_columnar:
            from .batching import feature_delivery

            cur.executemany(
                "INSERT IGNORE INTO ch_outbox(id,table_name,payload) VALUES(%s,%s,%s)",
                [feature_delivery(rid, batch) for batch in fresh],
            )
        connection.commit()


def unique_windows(messages):
    runs = defaultdict(dict)
    received = time.time_ns()
    for message in messages:
        batch = message.value
        if batch.get("scored_in_flink") is not True:
            raise ValueError("Parallel durability requires features scored by Flink")
        rid, day = batch["stream_run_id"], batch["day"]
        if "feature_rowbinary_v1" in batch:
            window_event_ids(batch)
        previous = runs[rid].get(day)
        if previous is None:
            runs[rid][day] = {**batch, "_received_at_ns": received}
        elif window_event_ids(previous) != window_event_ids(batch):
            raise InvalidReplayData(
                "Conflicting immutable feature windows in the same poll", message.offset
            )
    return runs


def commit_progress(runs, receipt):
    from .distributed import mysql, record_offset

    with mysql() as connection, connection.cursor() as cur:
        for rid in runs:
            cur.execute(
                "SELECT payload,status FROM stream_runs WHERE id=%s FOR UPDATE", (rid,)
            )
            run = cur.fetchone()
            if not run:
                raise InvalidReplayData("Unknown stream run")
            if run["status"] == "failed_integrity":
                continue
            spec = json.loads(run["payload"])
            if spec.get("inference_engine") != "flink-compiled-v1":
                raise ValueError(
                    "Parallel durability requires an immutable compiled run"
                )
            cur.execute(
                "SELECT COUNT(*) days, COALESCE(SUM(observations),0) n"
                " FROM feature_window_receipts WHERE run_id=%s",
                (rid,),
            )
            row = cur.fetchone()
            days, observations = row["days"], int(row["n"])
            if feature_progress(spec, days, observations):
                cur.execute(
                    "UPDATE stream_runs SET processed=%s,status='features_completed' WHERE id=%s",
                    (observations, rid),
                )
            else:
                cur.execute(
                    "UPDATE stream_runs SET processed=%s WHERE id=%s",
                    (observations, rid),
                )
        record_offset(cur, receipt)
        connection.commit()


def parallel_feature_messages(messages, pool, writers, compress, direct_columnar=False):
    if not messages:
        return
    runs = unique_windows(messages)
    if not (direct_columnar and os.getenv("CONTEST_COLUMNAR_ROWBINARY") == "1"):
        if any(
            "feature_rowbinary_v1" in batch
            for windows in runs.values()
            for batch in windows.values()
        ):
            raise ValueError("Packed feature windows require direct RowBinary storage")
    pending = []
    for rid, windows in runs.items():
        batches = list(windows.values())
        size = ceil(len(batches) / writers)
        pending.extend(
            pool.submit(
                persist_windows,
                rid,
                batches[index : index + size],
                compress,
                direct_columnar,
            )
            for index in range(0, len(batches), size)
        )
    # Wait for *all* writers, including on a partial failure. Their committed
    # windows carry durable receipts, so replay can safely fill any gaps.
    wait(pending)
    for future in pending:
        future.result()
    last = messages[-1]
    commit_progress(runs, ("features", last.partition, last.offset))
