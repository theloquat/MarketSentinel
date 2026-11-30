"""Asset-partitioned replay with a durable cursor per source partition."""

from concurrent.futures import ProcessPoolExecutor
from datetime import date, timedelta
from multiprocessing import get_context
import os
import time
import zlib

import orjson as json

from .contracts import canonical, identity
from .payloads import append_columnar_fact, columnar_day, wire_bytes


class NativeShardProducer:
    """Acknowledge an ordered shard batch before advancing its durable cursor."""

    def __init__(self, compression):
        from confluent_kafka import Producer

        self.client = Producer({
            "bootstrap.servers": os.getenv("CONTEST_KAFKA", "127.0.0.1:19092"),
            "enable.idempotence": True,
            "acks": "all",
            "compression.type": compression,
            "linger.ms": 10,
            "delivery.timeout.ms": 30_000,
            "queue.buffering.max.kbytes": 8 * 1024,
        })
        self.error = None

    def _ack(self, error, _message):
        if error is not None and self.error is None:
            self.error = error

    def send(self, topic, *, value, partition):
        deadline = time.monotonic() + 30
        while True:
            if self.error is not None:
                raise RuntimeError(f"Kafka shard delivery failed: {self.error}")
            try:
                self.client.produce(topic, value=value, partition=partition, on_delivery=self._ack)
                return
            except BufferError:
                if time.monotonic() >= deadline:
                    raise TimeoutError("Kafka shard producer queue remained full")
                self.client.poll(0.01)

    def confirm(self):
        remaining = self.client.flush(30)
        if self.error is not None:
            raise RuntimeError(f"Kafka shard delivery failed: {self.error}")
        if remaining:
            raise TimeoutError("Kafka did not acknowledge the complete shard batch")

    def close(self):
        self.client.flush(3)


def publish_shard(spec, shard, paths, starting_at, total, blocks, model_series):
    from .distributed import (
        OBSERVATION_BATCH_PREFIX,
        TOPICS,
        ch,
        mysql,
        producer,
        replay_rows,
    )

    if starting_at == total:
        return
    rid = spec["id"]
    rate = spec.get("rate_per_second", 0) * total / spec["input_records"]
    offset = timedelta(days=spec["watermark_offset_days"])
    started = time.monotonic()
    cursor = starting_at
    day = watermark = None
    kafka_batch, raw_batch, pending = [], [], []
    raw_binary = bytearray()
    rowbinary = os.getenv("CONTEST_COLUMNAR_ROWBINARY") == "1"
    run_bytes = rid.encode()
    raw_count = 0
    batch_size = int(os.getenv("CONTEST_OBSERVATION_BATCH_SIZE", "128"))
    commit_size = int(os.getenv("CONTEST_REPLAY_COMMIT_ROWS", "4000"))
    if not 1 <= batch_size <= 128 or not 500 <= commit_size <= 16000:
        raise ValueError("Invalid Kafka transport or replay commit size")
    kafka_bytes = 0
    compression = "lz4" if os.getenv("CONTEST_OBSERVATION_LZ4") == "1" else "gzip"
    native = os.getenv("CONTEST_NATIVE_REPLAY_KAFKA") == "1"
    publisher = NativeShardProducer(compression) if native else producer(compression=compression)

    def send():
        nonlocal kafka_bytes
        if kafka_batch:
            payload = (
                OBSERVATION_BATCH_PREFIX + b"\n".join(kafka_batch)
                if len(kafka_batch) > 1
                else kafka_batch[0]
            )
            receipt = publisher.send(TOPICS[0], value=payload, partition=shard)
            if receipt is not None:
                pending.append(receipt)
            kafka_batch.clear()
            kafka_bytes = 0

    def commit():
        nonlocal cursor, raw_count
        send()
        if native:
            publisher.confirm()
        else:
            for future in pending:
                future.get(timeout=30)
            pending.clear()
        if rowbinary:
            ch("INSERT INTO observations FORMAT RowBinary", bytes(raw_binary))
        else:
            ch("INSERT INTO observations FORMAT JSONEachRow", b"\n".join(raw_batch))
        with mysql() as connection, connection.cursor() as cur:
            cur.execute("SELECT status FROM stream_runs WHERE id=%s FOR UPDATE", (rid,))
            state = cur.fetchone()["status"]
            cur.execute(
                "UPDATE replay_shards SET sent=sent+%s WHERE run_id=%s AND shard=%s AND sent=%s",
                (raw_count, rid, shard, cursor),
            )
            if cur.rowcount != 1:
                raise ValueError("Parallel replay cursor changed unexpectedly")
            cur.execute(
                "UPDATE stream_runs SET sent=sent+%s WHERE id=%s", (raw_count, rid)
            )
            connection.commit()
        cursor += raw_count
        raw_count = 0
        raw_batch.clear()
        raw_binary.clear()
        if state == "failed_integrity":
            raise ValueError("Parallel replay failed integrity checks")
        return state == "pause_requested"

    try:
        for n, event in enumerate(
            replay_rows(paths, blocks, starting_at, total, arrow=True),
            start=1,
        ):
            if day != event["available_date"]:
                day = event["available_date"]
                watermark = (date.fromisoformat(day) + offset).isoformat()
                day_bytes = columnar_day(day) if rowbinary else None
            event["stream_run_id"] = rid
            event["watermark_date"] = watermark
            encoded = wire_bytes(event)
            if model_series is None:
                payload = encoded
            else:
                # The projection marker is internal to the Kafka transport.
                marker = (
                    b',"_model_input":true}'
                    if event["series_id"] in model_series
                    else b',"_model_input":false}'
                )
                payload = encoded[:-1] + marker
            if kafka_bytes + len(payload) >= 256 * 1024:
                send()
            kafka_batch.append(payload)
            kafka_bytes += len(payload) + 1
            if rowbinary:
                append_columnar_fact(
                    raw_binary, event["event_id"].encode(), run_bytes, day_bytes,
                    encoded,
                )
            else:
                raw_batch.append(json.dumps({
                    "id": event["event_id"], "run_id": rid, "day": day,
                    "payload": encoded.decode("utf-8"),
                }))
            raw_count += 1
            if len(kafka_batch) == batch_size:
                send()
            if rate and n % 128 == 0:
                delay = n / rate - (time.monotonic() - started)
                if delay > 0:
                    send()
                    time.sleep(delay)
            if raw_count == commit_size and commit():
                return
        if raw_count:
            commit()
        if cursor != total:
            raise ValueError(
                "Parallel replay shard did not publish every frozen observation"
            )
    finally:
        publisher.close()


def send_control(partitions, event):
    from .distributed import TOPICS, producer

    publisher = producer(linger_ms=0)
    try:
        futures = [
            publisher.send(TOPICS[0], value=event, partition=shard)
            for shard in range(partitions)
        ]
        for future in futures:
            future.get(timeout=30)
    finally:
        publisher.close()


def publish_shards(lab, spec):
    from .distributed import mysql, observation_partitions, replay_blocks
    from .models import load

    rid, partitions = spec["id"], observation_partitions()
    if partitions < 2:
        raise ValueError(
            "Parallel replay needs a fresh multi-partition capacity project"
        )
    paths = [[] for _ in range(partitions)]
    for series in lab.series(spec["dataset_id"]):
        if series["status"] == "ready":
            shard = zlib.crc32(series["id"].encode()) % partitions
            paths[shard].append(lab.root / series["path"])
    plans = [replay_blocks(group, spec["end"], block_rows=32_000, arrow=True) for group in paths]
    if sum(plan[0] for plan in plans) != spec["input_records"]:
        raise ValueError("Shard counts differ from the frozen replay manifest")
    with mysql() as connection, connection.cursor() as cur:
        cur.execute("SELECT sent FROM stream_runs WHERE id=%s FOR UPDATE", (rid,))
        sent = cur.fetchone()["sent"]
        cur.execute("SELECT shard,sent FROM replay_shards WHERE run_id=%s", (rid,))
        cursors = {row["shard"]: row["sent"] for row in cur.fetchall()}
        if not cursors and not sent:
            cur.executemany(
                "INSERT INTO replay_shards VALUES(%s,%s,0)",
                [(rid, i) for i in range(partitions)],
            )
            cursors = dict.fromkeys(range(partitions), 0)
        if set(cursors) != set(range(partitions)) or sum(cursors.values()) != sent:
            raise ValueError(
                "Parallel replay cannot resume a run with incompatible cursors"
            )
        connection.commit()
    offset = timedelta(days=spec["watermark_offset_days"])
    split_inference = os.getenv("CONTEST_SPLIT_COMPILED_INFERENCE") == "1"
    model_series = None
    if split_inference or not sent:
        card, artifact = load(lab, spec["model_id"])
    if split_inference:
        model_series = set(spec["core_ids"])
        model_series.update(column.rsplit(":", 1)[0] for column in artifact["columns"])
    if not sent:
        initial = date(2019, 9, 30)
        send_control(
            partitions,
            {
                "kind": "run_config",
                "stream_run_id": rid,
                "series_id": "_config",
                "event_id": identity([rid, "frozen-config-v1"]),
                "available_date": initial.isoformat(),
                "watermark_date": (initial + offset).isoformat(),
                "run_config": {
                    "spec": spec,
                    "card": card,
                    "artifact_canonical": canonical(artifact),
                },
            },
        )
    with ProcessPoolExecutor(
        max_workers=partitions, mp_context=get_context("spawn")
    ) as pool:
        tasks = [
            pool.submit(
                publish_shard, spec, i, group, cursors[i], plans[i][0], plans[i][2],
                model_series,
            )
            for i, group in enumerate(paths)
            if cursors[i] != plans[i][0]
        ]
        for future in tasks:
            future.result()
    with mysql() as connection, connection.cursor() as cur:
        cur.execute("SELECT sent FROM stream_runs WHERE id=%s", (rid,))
        sent = cur.fetchone()["sent"]
        if sent != spec["input_records"]:
            cur.execute(
                "UPDATE stream_runs SET status='paused' WHERE id=%s AND status='pause_requested'",
                (rid,),
            )
            if cur.rowcount != 1:
                raise ValueError("Parallel replay incomplete without an explicit pause")
            connection.commit()
            return {"id": rid, "status": "paused", "sent": sent}
    terminal = date.fromisoformat(spec["end"]) + timedelta(days=3)
    send_control(
        partitions,
        {
            "kind": "watermark_control",
            "stream_run_id": rid,
            "available_date": terminal.isoformat(),
            "watermark_date": (terminal + offset).isoformat(),
        },
    )
    with mysql() as connection, connection.cursor() as cur:
        cur.execute(
            "UPDATE stream_runs SET status='published' WHERE id=%s AND status NOT IN "
            "('features_completed','failed_integrity')",
            (rid,),
        )
        connection.commit()
