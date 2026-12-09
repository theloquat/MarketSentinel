"""Real Kafka/Flink path. SQLite is the offline reference, not the stream engine.

MySQL owns stream runs, idempotency, features and transactional outbox. ClickHouse
stores versioned facts; Redis is rebuildable. At-least-once delivery with stable IDs,
not an assertion of distributed cross-database exactly-once transactions.
"""

from __future__ import annotations

import argparse
import io
import orjson as json
import os
import time
import threading
import uuid
import zlib
from functools import lru_cache
from datetime import date, timedelta
from collections import Counter

import httpx
import redis
from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from minio import Minio

from .contracts import canonical, identity, utcnow
from .payloads import wire, wire_bytes, window_features
from .stream_integrity import consume_partition, decode_message

TOPICS = [
    "quantos.observations.v1",
    "quantos.features.v1",
    "quantos.states.v1",
    "quantos.alerts.v1",
    "quantos.late.v1",
    "quantos.persisted-states.v1",
]
OBSERVATION_BATCH_PREFIX = b"marketlab-observations-v1\n"
MAX_REPLAY_BLOCK_ROWS = 200_000


def observation_partitions():
    count = int(os.getenv("CONTEST_OBSERVATION_PARTITIONS", "1"))
    if not 1 <= count <= 8:
        raise ValueError("CONTEST_OBSERVATION_PARTITIONS must be 1–8")
    return count


def password():
    value = os.environ.get("CONTEST_PASSWORD")
    if not value:
        raise ValueError("缺少赛事独立配置，请运行 scripts/contest.sh setup")
    return value


def mysql():
    from .connections import POOL

    return POOL.connection()


def s3():
    return Minio(
        os.getenv("CONTEST_MINIO", "127.0.0.1:19000"),
        access_key="quantos",
        secret_key=password(),
        secure=False,
    )


@lru_cache(maxsize=16)
def object_model(model_id, expected_hash):
    response = s3().get_object("quantos", "models/" + model_id + ".json")
    try:
        artifact = json.loads(response.read())
    finally:
        response.close()
        response.release_conn()
    if identity(artifact) != expected_hash:
        raise ValueError("object store model hash mismatch")
    return artifact


@lru_cache(maxsize=1)
def cache():
    return redis.Redis(
        host=os.getenv("CONTEST_REDIS_HOST", "127.0.0.1"),
        port=int(os.getenv("CONTEST_REDIS_PORT", "6379")),
        socket_timeout=3,
    )


@lru_cache(maxsize=1)
def ch_client():
    return httpx.Client(
        timeout=30, limits=httpx.Limits(max_connections=4, max_keepalive_connections=4)
    )


def ch(query, data=None, database="quantos"):
    # Stable IDs + FINAL make bounded replay safe after uncertain HTTP outcomes.
    for attempt in range(4):
        try:
            r = ch_client().post(
                os.getenv("CONTEST_CLICKHOUSE", "http://127.0.0.1:18123"),
                params={"database": database, "query": query},
                content=data,
                auth=("quantos", password()),
            )
            if r.is_error:
                transient = r.status_code >= 500 and (
                    "MEMORY_LIMIT_EXCEEDED" in r.text
                    or r.status_code in (502, 503, 504)
                )
                if transient and attempt < 3:
                    time.sleep(0.5 * (2**attempt))
                    continue
                raise RuntimeError(f"ClickHouse {r.status_code}: {r.text[:1000]}")
            return r.text
        except httpx.TransportError:
            if attempt == 3:
                raise
            time.sleep(0.5 * (2**attempt))


def producer(linger_ms=10, *, compression="gzip"):
    return KafkaProducer(
        bootstrap_servers=os.getenv("CONTEST_KAFKA", "127.0.0.1:19092"),
        acks="all",
        retries=10,
        max_in_flight_requests_per_connection=1,
        value_serializer=lambda v: v if isinstance(v, bytes) else wire_bytes(v),
        compression_type=compression,
        linger_ms=linger_ms,
    )


def bootstrap():
    retention_bytes = int(os.getenv("CONTEST_KAFKA_RETENTION_BYTES", str(512 * 1024**2)))
    if not 512 * 1024**2 <= retention_bytes <= 32 * 1024**3:
        raise ValueError("Kafka topic retention must be 512 MiB–32 GiB per partition")
    with mysql() as c, c.cursor() as cur:
        for ddl in [
            "CREATE TABLE IF NOT EXISTS lab_meta(id VARCHAR(80) PRIMARY KEY, payload LONGTEXT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS stream_runs(id VARCHAR(40) PRIMARY KEY,payload LONGTEXT NOT NULL,status VARCHAR(30),sent BIGINT DEFAULT 0,processed BIGINT DEFAULT 0,error TEXT)",
            "CREATE TABLE IF NOT EXISTS day_features(run_id VARCHAR(40),day VARCHAR(10),payload LONGTEXT NOT NULL,PRIMARY KEY(run_id,day))",
            "CREATE TABLE IF NOT EXISTS feature_window_receipts(run_id VARCHAR(40),day VARCHAR(10),observations INT NOT NULL,PRIMARY KEY(run_id,day))",
            "CREATE TABLE IF NOT EXISTS replay_shards(run_id VARCHAR(40),shard INT,sent BIGINT NOT NULL,PRIMARY KEY(run_id,shard))",
            "CREATE TABLE IF NOT EXISTS stream_results(run_id VARCHAR(40),day VARCHAR(10),payload LONGTEXT NOT NULL,PRIMARY KEY(run_id,day))",
            "CREATE TABLE IF NOT EXISTS stream_alerts(id VARCHAR(64) PRIMARY KEY,run_id VARCHAR(40),day VARCHAR(10),payload LONGTEXT,disposition VARCHAR(20) DEFAULT 'open',note TEXT)",
            "CREATE TABLE IF NOT EXISTS outbox(id VARCHAR(100) PRIMARY KEY,topic VARCHAR(80),payload LONGTEXT,sent BOOLEAN DEFAULT FALSE)",
            "CREATE TABLE IF NOT EXISTS worker_offsets(worker VARCHAR(40),partition_id INT,last_offset BIGINT,PRIMARY KEY(worker,partition_id))",
            "CREATE TABLE IF NOT EXISTS replay_rejections(worker VARCHAR(40),partition_id INT,kafka_offset BIGINT,run_id VARCHAR(40),reason VARCHAR(300),payload_sample TEXT,PRIMARY KEY(worker,partition_id,kafka_offset))",
            "CREATE TABLE IF NOT EXISTS state_receipts(run_id VARCHAR(40),day VARCHAR(10),PRIMARY KEY(run_id,day))",
            "CREATE TABLE IF NOT EXISTS ch_outbox(id VARCHAR(100) PRIMARY KEY,table_name VARCHAR(20),payload LONGTEXT,sent BOOLEAN DEFAULT FALSE)",
            "CREATE TABLE IF NOT EXISTS worker_health(role VARCHAR(30) PRIMARY KEY,updated_at DATETIME(6))",
            "CREATE TABLE IF NOT EXISTS filter_states(run_id VARCHAR(40),day VARCHAR(10),payload TEXT,PRIMARY KEY(run_id,day))",
        ]:
            cur.execute(ddl)
        for table in ("outbox", "ch_outbox"):
            cur.execute(f"SHOW INDEX FROM {table} WHERE Key_name='pending_delivery'")
            if not cur.fetchone():
                cur.execute(f"CREATE INDEX pending_delivery ON {table}(sent,id)")
        c.commit()
    ch("CREATE DATABASE IF NOT EXISTS quantos", database="default")
    for table in ["observations", "features", "states", "alerts"]:
        ch(
            f"CREATE TABLE IF NOT EXISTS {table} (id String, run_id String, day Date, payload String) ENGINE=ReplacingMergeTree PARTITION BY toYYYYMM(day) ORDER BY (run_id,day,id)"
        )
    client = s3()
    if not client.bucket_exists("quantos"):
        client.make_bucket("quantos")
    admin = KafkaAdminClient(
        bootstrap_servers=os.getenv("CONTEST_KAFKA", "127.0.0.1:19092")
    )
    for topic in TOPICS:
        try:
            admin.create_topics(
                [
                    NewTopic(
                        topic,
                        num_partitions=observation_partitions() if topic == TOPICS[0] else 1,
                        replication_factor=1,
                        topic_configs={
                            "retention.ms": "604800000",
                            "retention.bytes": str(retention_bytes),
                        },
                    )
                ]
            )
        except TopicAlreadyExistsError:
            if topic == TOPICS[0] and observation_partitions() > 1:
                if len(admin.describe_topics([topic])[0]["partitions"]) != observation_partitions():
                    raise RuntimeError("Sharded replay requires a fresh observation topic")
    admin.close()
    print("bootstrap ready", flush=True)


def put_object(key, content):
    s3().put_object(
        "quantos",
        key,
        io.BytesIO(content),
        len(content),
        content_type="application/json",
    )


def start_stream(
    lab,
    model_id,
    start="2023-01-01",
    end="2026-05-02",
    threshold=0.75,
    cooldown=5,
    rate_per_second=0,
):
    from .features import CORE_NAMES
    from .models import load_for_replay

    card, artifact = load_for_replay(lab, model_id)
    if start > end:
        raise ValueError("start after end")
    if type(rate_per_second) is not int or not (
        rate_per_second == 0 or 500 <= rate_per_second <= 1000000
    ):
        raise ValueError("invalid replay input rate")
    rid = uuid.uuid4().hex[:24]
    metadata = lab.series(card["dataset_id"])
    spec = {
        "id": rid,
        "dataset_id": card["dataset_id"],
        "model_id": model_id,
        "inference_engine": os.getenv("CONTEST_INFERENCE_ENGINE", "python"),
        "start": start,
        "end": end,
        "warning_threshold": threshold,
        "cooldown_days": cooldown,
        "rate_per_second": rate_per_second,
        "engine": "kafka-flink-v1",
        "created_at": utcnow(),
        "core_ids": [s["id"] for s in metadata if s["name"] in CORE_NAMES],
    }
    obj = s3()
    # Data version and model are immutable and independently retrievable from object storage.
    manifest = lab.dataset(card["dataset_id"])
    obj.fput_object(
        "quantos", manifest["raw_object"], str(lab.root / manifest["raw_object"])
    )
    for s in metadata:
        if s["status"] == "ready":
            obj.fput_object("quantos", s["path"], str(lab.root / s["path"]))
    put_object("models/" + model_id + ".json", canonical(artifact).encode())
    with mysql() as c, c.cursor() as cur:
        # Separate replay watermark clock from historical decision dates. A shared
        # Flink job's watermark cannot move backwards when a new historical run starts.
        cur.execute(
            "INSERT IGNORE INTO lab_meta VALUES('replay_clock','\"2026-05-15\"')"
        )
        cur.execute("SELECT payload FROM lab_meta WHERE id='replay_clock' FOR UPDATE")
        clock_start = date.fromisoformat(
            json.loads(cur.fetchone()["payload"])
        ) + timedelta(days=10)
        cur.execute(
            "SELECT id FROM stream_runs WHERE status IN ('publishing','paused','pause_requested','publish_failed') LIMIT 1"
        )
        unfinished = cur.fetchone()
        if unfinished:
            raise ValueError(
                "先完成或恢复已有发布运行 " + unfinished["id"] + "，再建立新的历史回放"
            )
        spec["watermark_offset_days"] = (clock_start - date(2019, 10, 1)).days
        allocated_end = date.fromisoformat(end) + timedelta(
            days=spec["watermark_offset_days"] + 4
        )
        cur.execute(
            "UPDATE lab_meta SET payload=%s WHERE id='replay_clock'",
            (canonical(allocated_end.isoformat()),),
        )
        for key, payload in [
            ("dataset:" + card["dataset_id"], manifest),
            ("model:" + model_id, card),
            ("series:" + card["dataset_id"], metadata),
        ]:
            cur.execute(
                "INSERT INTO lab_meta VALUES(%s,%s) ON DUPLICATE KEY UPDATE payload=VALUES(payload)",
                (key, canonical(payload)),
            )
        cur.execute(
            "INSERT INTO stream_runs(id,payload,status) VALUES(%s,%s,%s)",
            (rid, canonical(spec), "publishing"),
        )
        c.commit()
    return spec


def publish_isolated(lab, rid):
    """Keep CPU-heavy replay serialization outside the HTTP/WS interpreter."""
    import re
    import subprocess
    import sys

    if not re.fullmatch(r"[a-f0-9]{24}", rid):
        raise ValueError("invalid stream run ID")
    path = lab.root / "reports" / ("publisher-" + rid + ".log")
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
    try:
        with os.fdopen(fd, "a") as output:
            subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "marketlab.distributed",
                    "publish",
                    "--run-id",
                    rid,
                ],
                env={**os.environ, "QUANTOS_CONTEST_DIR": str(lab.root.resolve())},
                stdout=output,
                stderr=subprocess.STDOUT,
                check=True,
                timeout=900,
            )
    except Exception:
        with mysql() as c, c.cursor() as cur:
            cur.execute(
                "UPDATE stream_runs SET status='publish_failed',error=COALESCE(error,'Isolated publisher failed; see local publisher log and resume explicitly.') WHERE id=%s AND status IN ('publishing','pause_requested')",
                (rid,),
            )
            c.commit()
        raise


def publish(lab, rid, max_records=None):
    with mysql() as lease, lease.cursor() as lock:
        lock.execute("SELECT GET_LOCK('quantos_stream_publisher',0) acquired")
        if not lock.fetchone()["acquired"]:
            raise ValueError("已有分布式发布器运行，不能重复启动")
        try:
            return _publish(lab, rid, max_records)
        finally:
            lock.execute("SELECT RELEASE_LOCK('quantos_stream_publisher')")


def replay_blocks(paths, end, *, block_rows=None, arrow=False):
    block_rows = block_rows or MAX_REPLAY_BLOCK_ROWS
    counts = Counter()
    if arrow:
        import pyarrow.compute as pc
        import pyarrow.parquet as parquet

        filters = [("available_date", ">=", "2019-10-01"), ("available_date", "<=", end)]
        for path in paths:
            available = parquet.read_table(path, columns=["available_date"], filters=filters)
            frequency = pc.value_counts(available["available_date"])
            days = frequency.field("values").to_pylist()
            counts.update(dict(zip(days, frequency.field("counts").to_pylist())))
    else:
        import pandas as pd

        for path in paths:
            available = pd.read_parquet(path, columns=["available_date"])["available_date"]
            eligible = available[(available >= "2019-10-01") & (available <= end)]
            counts.update(eligible.value_counts().to_dict())
    blocks = []
    low = high = None
    size = 0
    for day, n in sorted(counts.items()):
        if size and size + n > block_rows:
            blocks.append((low, high, size))
            low, size = None, 0
        low = low or day
        high = day
        size += n
    if size:
        blocks.append((low, high, size))
    return sum(counts.values()), len(counts), blocks


def replay_rows(paths, blocks, start, stop, *, arrow=False):
    if not arrow:
        import pandas as pd

    cursor = 0
    dataset = None
    for low, high, size in blocks:
        if cursor >= stop:
            return
        if cursor + size > start:
            filters = [("available_date", ">=", low), ("available_date", "<=", high)]
            if arrow:
                if dataset is None:
                    import pyarrow as pa
                    import pyarrow.dataset as ds
                    import pyarrow.parquet as parquet

                    # Keep the same union of source columns as concat_tables.
                    # One scanner dataset per shard lets Arrow reuse metadata
                    # and scan fragments in parallel for each bounded date block.
                    schema = pa.unify_schemas([parquet.read_schema(path) for path in paths])
                    dataset = ds.dataset(paths, format="parquet", schema=schema)
                    available = ds.field("available_date")
                table = dataset.to_table(
                    filter=(available >= low) & (available <= high),
                    batch_readahead=2,
                    fragment_readahead=2,
                ).sort_by([("available_date", "ascending"), ("series_id", "ascending")])
                if len(table) != size:
                    raise ValueError("Replay input no longer matches its immutable snapshot")
                begin = max(0, start - cursor)
                length = min(size, stop - cursor) - begin
                for batch in table.slice(begin, length).to_batches(max_chunksize=4096):
                    yield from batch.to_pylist()
                del table
                cursor += size
                continue
            frames = [
                pd.read_parquet(path, filters=filters)
                for path in paths
            ]
            frame = pd.concat(frames, ignore_index=True).sort_values(
                ["available_date", "series_id"]
            )
            if len(frame) != size:
                raise ValueError("Replay input no longer matches its immutable snapshot")
            part = frame.iloc[max(0, start - cursor): stop - cursor]
            columns = list(part.columns)
            for values in part.itertuples(index=False, name=None):
                yield dict(zip(columns, values))
            # Release the current block before loading another one.
            del part, frame, frames
        cursor += size


def _publish(lab, rid, max_records=None):
    with mysql() as c, c.cursor() as cur:
        cur.execute("SELECT * FROM stream_runs WHERE id=%s", (rid,))
        row = cur.fetchone()
    if not row:
        raise ValueError("stream run not found")
    if row["status"] == "failed_integrity":
        raise ValueError("完整性失败的回放需要新建运行")
    spec = json.loads(row["payload"])
    paths = [lab.root / s["path"] for s in lab.series(spec["dataset_id"])
             if s["status"] == "ready"]
    parallel = os.getenv("CONTEST_PARALLEL_PUBLISHER") == "1"
    arrow = parallel or os.getenv("CONTEST_ARROW_REPLAY") == "1"
    count, days, blocks = replay_blocks(paths, spec["end"], arrow=arrow)
    if not count or not 0 <= row["sent"] <= count:
        raise ValueError("Replay contains no observations or its confirmed cursor is invalid")
    spec["input_records"] = count
    spec["expected_days"] = days
    with mysql() as c, c.cursor() as cur:
        cur.execute(
            "UPDATE stream_runs SET payload=%s WHERE id=%s", (canonical(spec), rid)
        )
        c.commit()
    if parallel:
        from .parallel_publisher import publish_shards

        if max_records is not None:
            raise ValueError("Use API pause/resume with parallel publishing")
        return publish_shards(lab, spec)
    transport_size = int(os.getenv("CONTEST_OBSERVATION_BATCH_SIZE", "1"))
    if not 1 <= transport_size <= 128:
        raise ValueError("CONTEST_OBSERVATION_BATCH_SIZE must be 1–128")
    partitions = observation_partitions()
    pub = producer()
    raw_batch = []
    pending = []
    buffered = [[] for _ in range(partitions)]
    buffered_bytes = [0] * partitions
    route_key = rid.encode()

    def send_buffered(shard):
        events = buffered[shard]
        if events:
            payload = (
                OBSERVATION_BATCH_PREFIX + b"\n".join(events)
                if len(events) > 1
                else events[0]
            )
            pending.append(pub.send(
                TOPICS[0], value=payload, key=route_key, partition=shard,
            ))
            events.clear()
            buffered_bytes[shard] = 0

    def send_all_buffered():
        for shard in range(partitions):
            send_buffered(shard)

    def send_control(value):
        acknowledgements = [
            pub.send(TOPICS[0], value=value, key=route_key, partition=shard)
            for shard in range(partitions)
        ]
        for future in acknowledgements:
            future.get(timeout=30)

    try:
        if spec.get("inference_engine") == "flink-compiled-v1" and row["sent"] == 0:
            from .models import load

            card, artifact = load(lab, spec["model_id"])
            control = {
                "kind": "run_config",
                "stream_run_id": rid,
                "series_id": "_config",
                "event_id": identity([rid, "frozen-config-v1"]),
                "available_date": "2019-09-30",
                "watermark_date": (
                    date(2019, 9, 30)
                    + timedelta(days=spec.get("watermark_offset_days", 0))
                ).isoformat(),
                "run_config": {
                    "spec": spec,
                    "card": card,
                    "artifact_canonical": canonical(artifact),
                },
            }
            send_control(control)
        stop = (
            min(count, row["sent"] + max_records)
            if max_records is not None
            else count
        )
        rate = spec.get("rate_per_second", 0)
        # Preserve the original pause cadence at human replay speeds. At high input
        # rates, acknowledge larger bounded batches so durable I/O amortizes better.
        batch_size = 500
        if not rate or rate >= 5000:
            batch_size = int(os.getenv("CONTEST_REPLAY_COMMIT_ROWS", "2000"))
            if not 500 <= batch_size <= 16000:
                raise ValueError("CONTEST_REPLAY_COMMIT_ROWS must be 500–16000")
        watermark_offset = timedelta(days=spec.get("watermark_offset_days", 0))
        available_day = None
        watermark_day = None
        publish_started = time.monotonic()
        for offset, event in enumerate(
            replay_rows(paths, blocks, row["sent"], stop, arrow=arrow),
            start=row["sent"],
        ):
            if not arrow:
                for k, v in list(event.items()):
                    if hasattr(v, "tolist"):
                        event[k] = v.tolist()
            event["stream_run_id"] = rid
            if event["available_date"] != available_day:
                available_day = event["available_date"]
                watermark_day = (date.fromisoformat(available_day) + watermark_offset).isoformat()
            event["watermark_date"] = watermark_day
            encoded = wire(event)
            raw_batch.append(
                {
                    "id": event["event_id"],
                    "run_id": rid,
                    "day": available_day,
                    "payload": encoded,
                }
            )
            payload = encoded.encode()
            shard = zlib.crc32(event["series_id"].encode()) % partitions if partitions > 1 else 0
            if buffered_bytes[shard] + len(payload) >= 256 * 1024:
                send_buffered(shard)
            buffered[shard].append(payload)
            buffered_bytes[shard] += len(payload) + 1
            if len(buffered[shard]) == transport_size:
                send_buffered(shard)
            if rate and (offset + 1 - row["sent"]) % 32 == 0:
                delay = (offset + 1 - row["sent"]) / rate - (
                    time.monotonic() - publish_started
                )
                if delay > 0:
                    send_all_buffered()
                    time.sleep(delay)
            if len(raw_batch) == batch_size:
                send_all_buffered()
                for future in pending:
                    future.get(timeout=30)
                pending.clear()
                ch(
                    "INSERT INTO observations FORMAT JSONEachRow",
                    b"\n".join(json.dumps(v) for v in raw_batch),
                )
                raw_batch.clear()
                with mysql() as c, c.cursor() as cur:
                    cur.execute(
                        "SELECT status FROM stream_runs WHERE id=%s FOR UPDATE", (rid,)
                    )
                    status = cur.fetchone()["status"]
                    requested = status == "pause_requested"
                    if status not in ("features_completed", "failed_integrity"):
                        status = "paused" if requested else "publishing"
                    cur.execute(
                        "UPDATE stream_runs SET sent=%s,status=%s WHERE id=%s",
                        (offset + 1, status, rid),
                    )
                    c.commit()
                    if requested:
                        return {"id": rid, "status": "paused", "sent": offset + 1}
                    if status == "failed_integrity":
                        raise ValueError("完整性失败的回放需要新建运行")
        send_all_buffered()
        for future in pending:
            future.get(timeout=30)
        if raw_batch:
            ch(
                "INSERT INTO observations FORMAT JSONEachRow",
                b"\n".join(json.dumps(v) for v in raw_batch),
            )
        if stop < count:
            with mysql() as c, c.cursor() as cur:
                cur.execute(
                    "UPDATE stream_runs SET sent=%s,status='paused' WHERE id=%s "
                    "AND status NOT IN ('features_completed','failed_integrity')",
                    (stop, rid),
                )
                c.commit()
            return {"id": rid, "status": "paused", "sent": stop}
        # Explicit clock control advances watermarks. This is NOT fabricated market data.
        control = {
            "kind": "watermark_control",
            "stream_run_id": rid,
            "available_date": (
                date.fromisoformat(spec["end"]) + timedelta(days=3)
            ).isoformat(),
            "watermark_date": (
                date.fromisoformat(spec["end"])
                + timedelta(days=spec.get("watermark_offset_days", 0) + 3)
            ).isoformat(),
        }
        send_control(control)
        pub.flush()
        with mysql() as c, c.cursor() as cur:
            cur.execute(
                "UPDATE stream_runs SET sent=%s,"
                "status=CASE WHEN status IN ('features_completed','failed_integrity') "
                "THEN status ELSE 'published' END,payload=%s WHERE id=%s",
                (count, canonical(spec), rid),
            )
            c.commit()
    except BaseException as exc:
        with mysql() as c, c.cursor() as cur:
            cur.execute(
                "UPDATE stream_runs SET status=%s,error=%s WHERE id=%s "
                "AND status NOT IN ('features_completed','failed_integrity')",
                ("publish_failed", str(exc), rid),
            )
            c.commit()
        raise
    finally:
        pub.close()


def outbox(cur, key, topic, payload):
    cur.execute(
        "INSERT IGNORE INTO outbox(id,topic,payload) VALUES(%s,%s,%s)",
        (key, topic, canonical(payload)),
    )


def enqueue_ch(cur, table, rows):
    if not rows:
        return
    # One durable delivery envelope per window, retaining every original fact ID.
    key = table + ":batch:" + identity([(row["run_id"], row["id"]) for row in rows])
    cur.execute(
        "INSERT IGNORE INTO ch_outbox(id,table_name,payload) VALUES(%s,%s,%s)",
        (key, table, wire({"batch": rows})),
    )


def ch_facts(payload):
    value = json.loads(payload)
    return value["batch"] if "batch" in value else [value]


def feature_window_facts(cur, envelopes):
    decoded = [json.loads(row["payload"]) for row in envelopes]
    references = list(dict.fromkeys(
        tuple(value["feature_window"]) for value in decoded if "feature_window" in value
    ))
    windows = {}
    if references:
        cur.execute(
            "SELECT run_id,day,payload FROM day_features WHERE (run_id,day) IN ("
            + ",".join(["(%s,%s)"] * len(references)) + ")",
            tuple(part for reference in references for part in reference),
        )
        windows = {
            (row["run_id"], row["day"]): window_features(json.loads(row["payload"]))
            for row in cur.fetchall()
        }
        if windows.keys() != set(references):
            raise RuntimeError("analytical delivery references a missing committed feature window")
    for value in decoded:
        if "feature_window" in value:
            rid, day = value["feature_window"]
            for feature in windows[(rid, day)]:
                yield {
                    "id": feature["event_id"], "run_id": rid, "day": day,
                    "payload": wire(feature),
                }
        elif "batch" in value:
            yield from value["batch"]
        else:
            yield value


def flush_ch():
    # Batch small daily facts; avoid thousands of tiny MergeTree parts. Session lock
    # permits either worker to recover a pending batch without double ownership.
    with mysql() as c, c.cursor() as cur:
        cur.execute("SELECT GET_LOCK('quantos_ch_flush',0) acquired")
        if not cur.fetchone()["acquired"]:
            return 0
        try:
            cur.execute("SELECT * FROM ch_outbox WHERE sent=FALSE LIMIT 100")
            rows = cur.fetchall()
            for table in ("features", "states", "alerts"):
                group = [r for r in rows if r["table_name"] == table]
                if group:
                    facts = (
                        feature_window_facts(cur, group) if table == "features"
                        else (fact for row in group for fact in ch_facts(row["payload"]))
                    )
                    ch(
                        f"INSERT INTO {table} FORMAT JSONEachRow",
                        "\n".join(wire(fact) for fact in facts),
                    )
                    cur.execute(
                        "UPDATE ch_outbox SET sent=TRUE WHERE id IN ("
                        + ",".join(["%s"] * len(group))
                        + ")",
                        tuple(r["id"] for r in group),
                    )
            c.commit()
            return len(rows)
        finally:
            cur.execute("SELECT RELEASE_LOCK('quantos_ch_flush')")


def materialize(stop):
    import logging

    while not stop.is_set():
        try:
            if flush_ch() >= 100:
                continue
        except Exception:
            logging.exception("Analytical delivery delayed; durable envelope retained")
        stop.wait(0.25)


def drain(pub, role=None):
    with mysql() as c, c.cursor() as cur:
        if role:
            topics = [TOPICS[2]] if role == "features" else [TOPICS[3], TOPICS[5]]
            cur.execute(
                "SELECT * FROM outbox WHERE sent=FALSE AND topic IN ("
                + ",".join(["%s"] * len(topics))
                + ") ORDER BY id LIMIT 200",
                tuple(topics),
            )
        else:
            cur.execute("SELECT * FROM outbox WHERE sent=FALSE ORDER BY id LIMIT 200")
        rows = cur.fetchall()
        pending = []
        for row in rows:
            value = json.loads(row["payload"])
            pending.append(
                (
                    row,
                    value,
                    pub.send(
                        row["topic"],
                        value=value,
                        key=str(value.get("run_id", "")).encode(),
                    ),
                )
            )
        pipeline = cache().pipeline(transaction=False)
        for row, value, _ in pending:
            if row["topic"] in (TOPICS[2], TOPICS[5]):
                # Model facts and outbox have already committed. Cache never leads SQL.
                pipeline.eval(
                    "local old=redis.call('GET',KEYS[1]); if not old or cjson.decode(old)['day']<=ARGV[2] then redis.call('SET',KEYS[1],ARGV[1],'EX',86400); return 1; end; return 0",
                    1,
                    "quantos:state:" + value["run_id"],
                    wire(value),
                    value["day"],
                )
            if row["topic"] in (TOPICS[2], TOPICS[3], TOPICS[5]):
                pipeline.publish(
                    "quantos:events",
                    wire(
                        {
                            "type": (
                                "state"
                                if row["topic"] in (TOPICS[2], TOPICS[5])
                                else "alert"
                            ),
                            "event_id": row["id"],
                            "payload": value,
                            "published_at_ns": time.time_ns(),
                        }
                    ),
                )
        if pending:
            # The SQL transaction has already committed. WebSocket delivery can
            # proceed while Kafka delivers the same durable outbox entries.
            pipeline.execute()
            for _, _, future in pending:
                future.get(timeout=30)
            cur.execute(
                "UPDATE outbox SET sent=TRUE WHERE id IN ("
                + ",".join(["%s"] * len(rows))
                + ")",
                tuple(row["id"] for row in rows),
            )
            c.commit()
        return len(rows)


def consume(role, stop_event=None):
    stop_event = stop_event or threading.Event()
    topic = TOPICS[1] if role == "features" else TOPICS[2]
    writers = int(os.getenv("CONTEST_PARALLEL_FEATURE_WRITERS", "1")) if role == "features" else 1
    if not 1 <= writers <= 8:
        raise ValueError("CONTEST_PARALLEL_FEATURE_WRITERS must be 1–8")
    compress = os.getenv("CONTEST_FEATURE_WINDOW_COMPRESSION") == "1"
    direct_columnar = os.getenv("CONTEST_DIRECT_FEATURE_COLUMNAR") == "1"
    if direct_columnar and role == "features" and writers == 1:
        raise ValueError("Direct feature storage requires the parallel writer path")
    poll_windows = (
        int(os.getenv("CONTEST_FEATURE_POLL_WINDOWS", "64")) if writers > 1 else 64
    )
    if not 16 <= poll_windows <= 128:
        raise ValueError("CONTEST_FEATURE_POLL_WINDOWS must be 16–128")
    broker = os.getenv("CONTEST_KAFKA", "kafka:9092")
    fetch_bytes = (
        max(8, poll_windows // 8) * 1024 * 1024
        if role == "features" and (writers > 1 or os.getenv("CONTEST_FEATURE_TRANSACTION_WINDOWS"))
        else 1024 * 1024
    )
    consumer = KafkaConsumer(
        bootstrap_servers=broker,
        group_id="quantos-" + role + "-v1",
        auto_offset_reset="none",
        enable_auto_commit=False,
        value_deserializer=decode_message,
        max_poll_records=poll_windows,
        max_partition_fetch_bytes=fetch_bytes,
        fetch_max_wait_ms=10,
    )
    from .offsets import OffsetGuard, guarded_poll

    guard = OffsetGuard(consumer, role, mysql)
    consumer.subscribe([topic], listener=guard)
    wake = threading.Event()
    relay_stop = threading.Event()

    def relay():
        import logging

        pub = producer(linger_ms=0)
        try:
            while not relay_stop.is_set():
                wake.wait(0.1)
                wake.clear()
                try:
                    if drain(pub, role) >= 200:
                        wake.set()
                except Exception:
                    logging.exception(
                        "%s outbox delivery delayed; durable rows retained", role
                    )
                    relay_stop.wait(1)
        finally:
            pub.close()

    materializer = None
    if os.getenv("CONTEST_EXTERNAL_MATERIALIZER") != "1":
        materializer = threading.Thread(
            target=materialize, args=(relay_stop,), name=role + "-columnar", daemon=True
        )
        materializer.start()
    worker = threading.Thread(target=relay, name=role + "-outbox", daemon=True)
    worker.start()
    print(role + " worker ready", flush=True)
    heartbeat = 0
    last_broker_commit = 0
    broker_dirty = False
    pool = None
    try:
        if writers > 1:
            from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
            from multiprocessing import get_context
            from .parallel_features import initialize_writer, parallel_feature_messages

            mode = os.getenv("CONTEST_FEATURE_WRITER_MODE", "process")
            if mode == "thread":
                pool = ThreadPoolExecutor(max_workers=writers)
            elif mode == "process":
                pool = ProcessPoolExecutor(max_workers=writers, mp_context=get_context("spawn"))
            else:
                raise ValueError("CONTEST_FEATURE_WRITER_MODE must be process or thread")
            ready = [pool.submit(initialize_writer) for _ in range(writers)]
            for future in ready:
                future.result()
        from .batching import feature_messages, state_messages

        def process(messages):
            if role == "alerts":
                state_messages(messages, role)
            elif pool is None:
                feature_messages(messages, role)
            else:
                parallel_feature_messages(messages, pool, writers, compress, direct_columnar)

        while not stop_event.is_set():
            batches = guarded_poll(consumer, guard)
            if time.monotonic() - heartbeat >= 5:
                with mysql() as c, c.cursor() as cur:
                    cur.execute(
                        "INSERT INTO worker_health VALUES(%s,UTC_TIMESTAMP(6)) ON DUPLICATE KEY UPDATE updated_at=UTC_TIMESTAMP(6)",
                        (role,),
                    )
                    c.commit()
                heartbeat = time.monotonic()
            for _, messages in batches.items():
                consume_partition(
                    messages, role, process, lambda message, error: reject_message(role, message, error)
                )
                if messages:
                    wake.set()
                    broker_dirty = True
                del messages
            # Recovery seeks from the transactional SQL ledger. Kafka's group
            # offset is an async progress mirror, committed only after all
            # partitions returned by this poll have completed their transactions.
            if broker_dirty and time.monotonic() - last_broker_commit >= 0.1:
                consumer.commit_async()
                last_broker_commit = time.monotonic()
                broker_dirty = False
            idle = not any(batches.values())
            del batches
            stop_event.wait(0.01 if idle else 0)
    finally:
        if pool:
            pool.shutdown(wait=True, cancel_futures=True)
        consumer.close()
        relay_stop.set()
        wake.set()
        worker.join(timeout=10)
        if materializer:
            materializer.join(timeout=10)


def record_offset(cur, receipt):
    if receipt:
        cur.execute(
            "INSERT INTO worker_offsets VALUES(%s,%s,%s) ON DUPLICATE KEY UPDATE last_offset=GREATEST(last_offset,VALUES(last_offset))",
            receipt,
        )


def reject_message(role, message, error):
    value = message.value
    sample = value if isinstance(value, bytes) else json.dumps(value)
    rid = value.get("stream_run_id", value.get("run_id")) if isinstance(value, dict) else None
    if not isinstance(rid, str) or not 1 <= len(rid) <= 40:
        rid = None
    reason = error.reason[:300]
    receipt = role, message.partition, message.offset
    with mysql() as connection, connection.cursor() as cur:
        if rid:
            cur.execute(
                "UPDATE stream_runs SET status='failed_integrity',error=%s "
                "WHERE id=%s AND status<>'failed_integrity'",
                (reason, rid),
            )
        cur.execute(
            "INSERT IGNORE INTO replay_rejections VALUES(%s,%s,%s,%s,%s,%s)",
            (*receipt, rid, reason, sample[:4096].decode("utf-8", errors="replace")),
        )
        record_offset(cur, receipt)
        connection.commit()


def handle_features(batch, receipt=None):
    from .batching import feature_group

    return feature_group([batch], receipt)


def handle_state(result, receipt=None):
    from .batching import state_group

    return state_group([result], receipt)


def hot_state(rid):
    key = "quantos:state:" + rid
    value = cache().get(key)
    if value:
        return json.loads(value)
    with mysql() as c, c.cursor() as cur:
        cur.execute(
            "SELECT payload FROM stream_results WHERE run_id=%s ORDER BY day DESC LIMIT 1",
            (rid,),
        )
        row = cur.fetchone()
    if not row:
        return None
    cache().set(key, row["payload"], ex=86400, nx=True)
    return json.loads(row["payload"])


def infrastructure_status():
    checks = {}

    def check(name, fn):
        try:
            checks[name] = bool(fn())
        except Exception:
            checks[name] = False

    def db_check():
        with mysql() as c, c.cursor() as cur:
            cur.execute("SELECT 1")
            return bool(cur.fetchone())

    def workers():
        with mysql() as c, c.cursor() as cur:
            cur.execute(
                "SELECT role FROM worker_health WHERE updated_at>UTC_TIMESTAMP()-INTERVAL 30 SECOND"
            )
            return {r["role"] for r in cur.fetchall()} == {"features", "alerts"}

    def flink():
        url = os.getenv(
            "CONTEST_FLINK",
            (
                "http://jobmanager:8081"
                if os.getenv("CONTEST_MYSQL_HOST")
                else "http://127.0.0.1:18081"
            ),
        )
        r = httpx.get(url + "/jobs/overview", timeout=3)
        r.raise_for_status()
        return any(j["state"] == "RUNNING" for j in r.json()["jobs"])

    def kafka_check():
        admin = KafkaAdminClient(
            bootstrap_servers=os.getenv("CONTEST_KAFKA", "127.0.0.1:19092"),
            request_timeout_ms=3000,
            api_version_auto_timeout_ms=2000,
        )
        try:
            return set(TOPICS).issubset(set(admin.list_topics()))
        finally:
            admin.close()

    check("mysql", db_check)
    check("redis", lambda: cache().ping())
    check("minio", lambda: s3().bucket_exists("quantos"))
    check("clickhouse", lambda: ch("SELECT 1").strip() == "1")
    check("flink", flink)
    check("kafka", kafka_check)
    check("workers", workers)
    return {
        "available": checks.get("mysql", False),
        "ready": all(checks.values()),
        "components": checks,
    }


def stream_rows(table, rid=None, limit=500):
    if table not in {"stream_runs", "stream_results", "stream_alerts"}:
        raise ValueError("invalid table")
    with mysql() as c, c.cursor() as cur:
        if rid:
            column = "id" if table == "stream_runs" else "run_id"
            order = "id" if table == "stream_runs" else "day"
            cur.execute(
                f"SELECT * FROM {table} WHERE {column}=%s ORDER BY {order} LIMIT %s",
                (rid, limit),
            )
        else:
            cur.execute(f"SELECT * FROM {table} LIMIT %s", (limit,))
        return [{**r, "payload": json.loads(r["payload"])} for r in cur.fetchall()]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("role", choices=["bootstrap", "features", "alerts", "publish", "materialize"])
    p.add_argument("--run-id")
    a = p.parse_args()
    if a.role == "bootstrap":
        bootstrap()
    elif a.role == "publish":
        from .storage import Lab

        publish(Lab(), a.run_id)
    elif a.role == "materialize":
        materialize(threading.Event())
    else:
        consume(a.role)


if __name__ == "__main__":
    main()
