#!/usr/bin/env python3
"""Measure sustained input and committed output on a disposable contest stack."""

from __future__ import annotations

import argparse
from datetime import date, timedelta
from hashlib import sha256
import json
from pathlib import Path
import platform
import pstats
import shutil
import signal
import subprocess
import threading
import time
import uuid

import httpx
import numpy as np
import pandas as pd

from verify_clean_contest import ROOT, image_ids, isolated_project, run, wait_http, wait_task
from marketlab.contracts import POLICY, canonical, identity
from marketlab.features import CORE_NAMES, panel, per_series
from marketlab.modeling import fit_candidate, score_frame
from marketlab.models import load
from marketlab.storage import Lab


def fixture(workspace, series_count, days, row_group_rows):
    lab = Lab(workspace)
    recipe = canonical({"fixture": "capacity-v1", "series": series_count, "days": days})
    dataset_id = identity(recipe)[:24]
    raw = "raw/" + dataset_id + "-synthetic.json"
    (lab.root / raw).write_text(recipe + "\n", encoding="utf-8")
    source_hash = sha256((lab.root / raw).read_bytes()).hexdigest()
    start = date(2020, 1, 1)
    business_days = [start + timedelta(days=i) for i in range(days)]
    observations = [(d - timedelta(days=2)).isoformat() for d in business_days]
    available = [d.isoformat() for d in business_days]
    ticks = np.arange(days)
    series = []
    spot_checks = {}
    for index in range(series_count):
        sid = f"cap-{index:06d}"
        path = "lake/" + sid + ".parquet"
        name = CORE_NAMES[index] if index < len(CORE_NAMES) else sid
        is_yield = index == len(CORE_NAMES) - 1
        quote_kind = "yield" if is_yield else "close"
        unit = "percentage_point" if is_yield else "index_points"
        noise = np.random.default_rng(index).normal(0, 0.006, days)
        change = noise + np.sin(ticks / (11 + index % 13)) * 0.011
        values = 4 + np.cumsum(change) if is_yield else 100 * np.exp(np.cumsum(change))
        frame = pd.DataFrame(
            {
                "dataset_id": dataset_id,
                "series_id": sid,
                "event_id": [
                    sha256(f"{dataset_id}/{sid}/{d}".encode()).hexdigest()
                    for d in available
                ],
                "observation_date": observations,
                "available_date": available,
                "value": values,
                "quote_kind": quote_kind,
                "unit": unit,
                "source_file": raw,
                "source_hash": source_hash,
                "source_row": ticks + 2,
                "calendar": "synthetic_daily",
                "availability_policy": POLICY,
                "quality_flags": [[] for _ in available],
            }
        )
        frame.to_parquet(lab.root / path, index=False, row_group_size=row_group_rows)
        if index in {0, len(CORE_NAMES) - 1, series_count // 2, series_count - 1}:
            for row in (
                per_series(frame).iloc[[0, 20, days // 2, days - 1]].to_dict("records")
            ):
                spot_checks[row["event_id"]] = {
                    "day": row["available_date"],
                    **{
                        k: float(row[k]) if pd.notna(row[k]) else None
                        for k in ("mean20", "vol20", "momentum20", "change1")
                    },
                }
        series.append(
            (
                dataset_id,
                sid,
                canonical(
                    {
                        "id": sid,
                        "name": name,
                        "path": path,
                        "status": "ready",
                        "quote_kind": quote_kind,
                        "unit": unit,
                    }
                ),
            )
        )
    with lab.db() as db:
        db.execute(
            "INSERT INTO datasets VALUES(?,?,?)",
            (
                dataset_id,
                canonical(
                    {
                        "id": dataset_id,
                        "raw_object": raw,
                        "source_hash": source_hash,
                        "series_count": series_count,
                        "observation_count": series_count * days,
                        "synthetic_capacity_fixture": True,
                    }
                ),
                "ready",
            ),
        )
        db.executemany("INSERT INTO series VALUES(?,?,?)", series)
    card = fit_candidate(
        lab, dataset_id, available[159], method="hmm", reduction="pca95"
    )
    _, model = load(lab, card["id"])
    frame, columns, _ = panel(lab, dataset_id)
    history = {r["day"]: r for r in score_frame(model, frame, columns)}
    replay_start = available[160]
    expected = {day: r for day, r in history.items() if day >= replay_start}
    return (
        {
            "model_id": card["id"],
            "start": replay_start,
            "end": available[-1],
        },
        expected,
        spot_checks,
    )


def steady_measurement(samples, duration):
    # Exclude preparation and the final drain. The first observed traffic establishes
    # the first possible steady interval; the report keeps every raw sample.
    active = [s for s in samples if s["status"] == "publishing" and s["sent"] > 0]
    if len(active) < 2:
        return {"seconds": 0, "evaluated": False}
    start = mark = active[0]
    intervals = []
    for end in active[1:]:
        elapsed = end["seconds"] - mark["seconds"]
        if elapsed >= 5:
            intervals.append(
                {
                    metric: (end[metric] - mark[metric]) / elapsed
                    for metric in ("sent", "processed")
                }
            )
            mark = end
    seconds = mark["seconds"] - start["seconds"]
    growth = (mark["sent"] - mark["processed"]) - (start["sent"] - start["processed"])
    return {
        "seconds": seconds,
        "evaluated": seconds >= duration and bool(intervals),
        "minimum_five_second_sent_rate": min((i["sent"] for i in intervals), default=0),
        "minimum_five_second_processed_rate": min(
            (i["processed"] for i in intervals), default=0
        ),
        "feature_backlog_growth": growth,
        "five_second_intervals": len(intervals),
    }


def warmup_pipeline(client, spec, expected, days):
    warmup = {
        **spec,
        "end": (date.fromisoformat(spec["start"]) + timedelta(days=days - 1)).isoformat(),
        "rate_per_second": 60000,
    }
    response = client.post("/api/lab/stream", json=warmup)
    response.raise_for_status()
    run_id = response.json()["run_id"]
    wait_task(client, response, timeout=180)
    expected_states = sum(day <= warmup["end"] for day in expected)
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        progress = client.get(f"/api/lab/stream/{run_id}/progress")
        progress.raise_for_status()
        row = progress.json()
        if row["status"] in ("publish_failed", "failed_integrity"):
            raise RuntimeError(f"Warmup stopped in {row['status']}")
        if row["status"] == "features_completed":
            result = client.get(f"/api/lab/stream/{run_id}")
            result.raise_for_status()
            data = result.json()
            latest_day = (data["latest"] or {}).get("day")
            if len(data["items"]) == expected_states and latest_day == warmup["end"]:
                return {"observations": row["sent"], "states": expected_states}
        time.sleep(1)
    raise TimeoutError("Warmup features and states did not finish")


DIAGNOSTIC = """
import json
import sys
import time
from marketlab.distributed import cache, ch, mysql

rid = sys.argv[1]
expected_states = int(sys.argv[2])
keys = json.loads(sys.argv[3])
materialization_started = time.monotonic()
for _ in range(120):
    with mysql() as connection, connection.cursor() as cur:
        pending = {}
        for table in ("outbox", "ch_outbox"):
            cur.execute("SELECT count(*) n FROM " + table + " WHERE sent=FALSE")
            pending[table] = cur.fetchone()["n"]
        cur.execute("SELECT count(*) n FROM stream_results WHERE run_id=%s", (rid,))
        state_count = cur.fetchone()["n"]
    if state_count == expected_states and not any(pending.values()):
        break
    time.sleep(1)
materialization_wait = time.monotonic() - materialization_started
with mysql() as connection, connection.cursor() as cur:
    cur.execute("SELECT day,payload FROM stream_results WHERE run_id=%s ORDER BY day", (rid,))
    states = [json.loads(row['payload']) for row in cur.fetchall()]
    cur.execute("SELECT day FROM stream_alerts WHERE run_id=%s ORDER BY day", (rid,))
    alerts = [row["day"] for row in cur.fetchall()]
    cur.execute(
        "SELECT COALESCE(JSON_EXTRACT(payload, '$.feature_count'),"
        " JSON_LENGTH(payload, '$.features')) AS n,"
        " JSON_EXTRACT(payload, '$.features_completed_at_ns') AS computed_ns,"
        " JSON_EXTRACT(payload, '$._received_at_ns') AS consumed_ns"
        " FROM day_features WHERE run_id=%s ORDER BY day", (rid,),
    )
    feature_windows = [
        {key: int(value) for key, value in row.items() if value not in (None, "null")}
        for row in cur.fetchall()
    ]
counts, checksums = {}, {}
for table in ("observations", "features", "states", "alerts"):
    checksummed = table in ("observations", "features")
    columns = "count(),sum(cityHash64(id)),groupBitXor(cityHash64(id))" if checksummed else "count()"
    run_filter = "run_id=" + repr(rid)
    low, high = map(int, ch(f"SELECT min(toYear(day)),max(toYear(day)) "
                           f"FROM {table} WHERE {run_filter}").split())
    count = total = parity = 0
    for year in range(max(1970, low), high + 1):
        # FINAL deduplicates stable IDs. Bounded ranges avoid merging decades of
        # monthly parts together just to verify a long synthetic replay.
        values = list(map(int, ch(f"SELECT {columns} FROM {table} FINAL "
            f"WHERE {run_filter} AND day >= '{year}-01-01' AND day < '{year + 1}-01-01' "
            "SETTINGS do_not_merge_across_partitions_select_final=1, max_threads=1").split()))
        count += values[0]
        if checksummed:
            total = (total + values[1]) % (1 << 64)
            parity ^= values[2]
    counts[table] = count
    if checksummed:
        checksums[table] = f"{total}\t{parity}"
hot = cache().get("quantos:state:" + rid)
days = ",".join(repr(day) for day in sorted(set(keys.values())))
ids = ",".join(repr(event_id) for event_id in keys)
spot_checks = [
    json.loads(line) for line in ch(
        "SELECT id,payload FROM features FINAL WHERE run_id=" + repr(rid)
        + " AND day IN (" + days + ") AND id IN (" + ids + ") FORMAT JSONEachRow"
    ).splitlines()
]
print(json.dumps({"pending": pending, "counts": counts, "states": states,
                  "checksums": checksums, "warning_days": alerts,
                  "feature_windows": feature_windows, "feature_samples": spot_checks,
                  "materialization_wait_after_feature_completion_seconds": materialization_wait,
                  "latest_day": json.loads(hot)["day"] if hot else None}))
"""


def capture_resources(compose, done, samples, clock, worker_control=None):
    listing = subprocess.check_output(compose + ["ps", "-q"], text=True, timeout=10)
    containers = listing.split()
    data_api = subprocess.check_output(
        compose + ["ps", "-q", "data-api"], text=True, timeout=10
    ).strip()
    reading = (
        "from pathlib import Path; import json;"
        "c=Path('/proc/stat').read_text().splitlines()[0].split()[1:];"
        "m=next(i.split()[1] for i in Path('/proc/meminfo').read_text().splitlines() "
        "if i.startswith('MemAvailable:'));"
        "p={i:Path('/proc/pressure/'+i).read_text() for i in ('cpu','memory','io')};"
        "print(json.dumps({'cpu_ticks':list(map(int,c)), 'available_memory_kib':int(m),"
        " 'pressure':p}))"
    )
    while containers and not done.is_set():
        captured = subprocess.run(
            ["docker", "stats", "--no-stream", "--format", "{{json .}}", *containers],
            capture_output=True,
            text=True,
            timeout=15,
        )
        if captured.returncode:
            samples.append({"seconds": time.monotonic() - clock, "unavailable": True})
            return
        sample = {
            "seconds": time.monotonic() - clock,
            "containers": [json.loads(line) for line in captured.stdout.splitlines()],
        }
        vm = subprocess.run(
            ["docker", "exec", data_api, "python", "-c", reading],
            capture_output=True,
            text=True,
            timeout=5,
        )
        if vm.returncode == 0:
            sample["docker_vm"] = json.loads(vm.stdout)
        if worker_control is not None:
            try:
                lines = subprocess.check_output(
                    worker_control("stats"), text=True, timeout=12, stderr=subprocess.DEVNULL,
                ).splitlines()
                sample["worker_container"], sample["worker_vm"] = map(json.loads, lines)
            except (subprocess.SubprocessError, ValueError):
                sample["worker_metrics_unavailable"] = True
        samples.append(sample)
        done.wait(4)


def benchmark(args, report, folder):
    started_at = int(time.time())
    tag = uuid.uuid4().hex[:10]
    project, compose, base, workspace = isolated_project(folder, "capacity-" + tag)
    with (folder / "secrets.env").open("a") as config:
        if args.asset_partitions > 1:
            config.write(f"CONTEST_OBSERVATION_PARTITIONS={args.asset_partitions}\n")
        if args.flink_keyed_parallelism:
            config.write(f"CONTEST_FLINK_KEYED_PARALLELISM={args.flink_keyed_parallelism}\n")
        if args.asset_partitions > 1 or args.flink_process_memory_mib:
            memory = args.flink_process_memory_mib or 1024 + 256 * args.asset_partitions
            config.write(f"CONTEST_FLINK_PROCESS_MEMORY={memory}m\n")
            config.write(f"CONTEST_FLINK_CONTAINER_MEMORY={memory + 300}m\n")
    resources = subprocess.check_output(
        ["docker", "info", "--format", "{{.NCPU}} {{.MemTotal}}"], text=True
    ).split()
    report.update(
        project=project,
        image_ids=image_ids(args.app_image, args.flink_image),
        docker={"logical_cpus": int(resources[0]), "memory_bytes": int(resources[1])},
    )
    services = {}
    if args.kafka_retention_mib != 512:
        retention_bytes = str(args.kafka_retention_mib * 1024 * 1024)
        services["kafka"] = {
            "environment": {"KAFKA_LOG_RETENTION_BYTES": retention_bytes}
        }
        services["bootstrap"] = {
            "environment": {"CONTEST_KAFKA_RETENTION_BYTES": retention_bytes}
        }
    flink_env = {}
    if args.flink_buffer_timeout_ms != 1:
        flink_env["CONTEST_FLINK_BUFFER_TIMEOUT_MS"] = str(args.flink_buffer_timeout_ms)
    if args.flink_parallel_days:
        flink_env["CONTEST_FLINK_PARALLEL_DAYS"] = "1"
    if args.split_compiled_inference:
        flink_env["CONTEST_SPLIT_COMPILED_INFERENCE"] = "1"
    if args.feature_lz4:
        flink_env["CONTEST_FEATURE_LZ4"] = "1"
    if args.flink_feature_rowbinary:
        flink_env["CONTEST_FLINK_FEATURE_ROWBINARY"] = "1"
    if flink_env:
        services["jobmanager"] = {"environment": flink_env}
    publisher_env = {}
    if args.kafka_batch_size > 1:
        publisher_env["CONTEST_OBSERVATION_BATCH_SIZE"] = str(args.kafka_batch_size)
    if args.arrow_publisher:
        publisher_env["CONTEST_ARROW_REPLAY"] = "1"
    if args.publisher_commit_rows:
        publisher_env["CONTEST_REPLAY_COMMIT_ROWS"] = str(args.publisher_commit_rows)
    if args.parallel_publisher:
        publisher_env["CONTEST_PARALLEL_PUBLISHER"] = "1"
    if args.observation_lz4:
        publisher_env["CONTEST_OBSERVATION_LZ4"] = "1"
    if args.native_replay_kafka:
        publisher_env["CONTEST_NATIVE_REPLAY_KAFKA"] = "1"
    if args.split_compiled_inference:
        publisher_env["CONTEST_SPLIT_COMPILED_INFERENCE"] = "1"
    if args.columnar_rowbinary:
        publisher_env["CONTEST_COLUMNAR_ROWBINARY"] = "1"
    if publisher_env:
        services["data-api"] = {"environment": publisher_env}
    if args.parallel_publisher:
        services["data-api"]["mem_limit"] = f"{900 + 236 * args.asset_partitions}m"
    feature_env = {}
    if args.profile_feature_consumer:
        feature_env["CONTEST_PROFILE"] = "1"
    if args.feature_transaction_windows:
        feature_env["CONTEST_FEATURE_TRANSACTION_WINDOWS"] = str(
            args.feature_transaction_windows
        )
    if args.compress_feature_windows:
        feature_env["CONTEST_FEATURE_WINDOW_COMPRESSION"] = "1"
    if args.feature_writers > 1:
        feature_env["CONTEST_PARALLEL_FEATURE_WRITERS"] = str(args.feature_writers)
        feature_env["CONTEST_FEATURE_WRITER_MODE"] = args.feature_writer_mode
    if args.feature_poll_windows != 64:
        feature_env["CONTEST_FEATURE_POLL_WINDOWS"] = str(args.feature_poll_windows)
    if args.direct_columnar:
        feature_env["CONTEST_DIRECT_FEATURE_COLUMNAR"] = "1"
    if args.columnar_rowbinary:
        feature_env["CONTEST_COLUMNAR_ROWBINARY"] = "1"
    if args.external_materializer:
        feature_env["CONTEST_EXTERNAL_MATERIALIZER"] = "1"
        services["alerts"] = {"environment": {"CONTEST_EXTERNAL_MATERIALIZER": "1"}}
        services["columnar"] = {
            "volumes": [str(workspace) + ":/contest"],
        }
        compose += ["--profile", "capacity"]
    for name in ("bootstrap", "data-api", "feature-model", "alerts", "columnar"):
        services.setdefault(name, {})["image"] = args.app_image
    for name in ("jobmanager", "taskmanager"):
        services.setdefault(name, {})["image"] = args.flink_image
    if feature_env:
        services["feature-model"]["environment"] = feature_env
    if args.feature_writers > 1 or args.feature_memory_mib:
        extra_memory = 60 if args.feature_writer_mode == "thread" else 160
        poll_memory = max(0, args.feature_poll_windows - 64) * 4
        memory_limit = args.feature_memory_mib or (450 + args.feature_writers * extra_memory + poll_memory)
        services["feature-model"]["mem_limit"] = f"{memory_limit}m"
        report["feature_memory_mib"] = memory_limit
    if services:
        override = folder / "capacity-overrides.json"
        override.write_text(json.dumps({"services": services}))
        compose += ["-f", str(override)]

    def worker_control(action):
        if args.flink_feature_rowbinary and action in ("start", "ping"):
            action += "-packed"
        return [str(args.remote_worker_control.resolve()), action, project]

    def start_worker():
        password = next(
            line.removeprefix("CONTEST_PASSWORD=")
            for line in (folder / "secrets.env").read_text().splitlines()
            if line.startswith("CONTEST_PASSWORD=")
        )
        subprocess.run(
            worker_control("start"), input=password + "\n", text=True, check=True, timeout=70,
        )

    external_worker = args.remote_worker_control is not None
    worker_attempted = False
    if external_worker:
        compose += ["-f", str(args.remote_worker_overlay.resolve())]
        report["topology"] = {
            "hosts": 2,
            "worker_image": subprocess.check_output(
                worker_control("ping"), text=True, timeout=15,
            ).strip(),
        }
    done = threading.Event()
    monitor = None
    try:
        spec, expected, feature_samples = fixture(
            workspace, args.series, args.days, args.parquet_row_group_rows or None,
        )
        run(compose + ["up", "-d", "--no-build"], folder / "start.log", timeout=300)
        if external_worker:
            worker_attempted = True
            start_worker()
        with httpx.Client(base_url=base, timeout=45) as client:
            wait_http(client)
            password = next(
                line.split()[1]
                for line in (workspace / "access/credentials.txt")
                .read_text()
                .splitlines()
                if line.startswith("admin ")
            )
            client.post(
                "/auth/login", json={"username": "admin", "password": password}
            ).raise_for_status()
            wait_http(client, "/api/lab/stream")
            for _ in range(120):
                if client.get("/api/lab/stream").json().get("ready"):
                    break
                time.sleep(1)
            else:
                raise TimeoutError(
                    "Isolated Flink job and workers did not become ready"
                )
            if args.warmup_days:
                report["warmup"] = warmup_pipeline(client, spec, expected, args.warmup_days)
            clock = time.monotonic()
            if args.sample_resources:
                report["resource_samples"] = []
                monitor = threading.Thread(
                    target=capture_resources,
                    daemon=True,
                    args=(
                        compose, done, report["resource_samples"], clock,
                        worker_control if external_worker else None,
                    ),
                )
                monitor.start()
            response = client.post(
                "/api/lab/stream", json={**spec, "rate_per_second": args.rate}
            )
            response.raise_for_status()
            task = response.json()
            rid = task["run_id"]
            task_id = task["task_id"]
            report["run_id"] = rid
            samples = report["samples"]
            while time.monotonic() - clock < args.timeout:
                progress = client.get(f"/api/lab/stream/{rid}/progress")
                progress.raise_for_status()
                row = progress.json()
                samples.append(
                    {
                        "seconds": time.monotonic() - clock,
                        **{k: row[k] for k in ("status", "sent", "processed")},
                    }
                )
                if (
                    args.pause_after_observations
                    and "pause_resume" not in report
                    and row["status"] == "publishing"
                    and row["sent"] >= args.pause_after_observations
                ):
                    client.post(
                        f"/api/lab/stream/{rid}/pause", json={}
                    ).raise_for_status()
                    report["pause_resume"] = {"requested_at": row["sent"]}
                if row["status"] == "paused":
                    if (
                        not args.pause_after_observations
                        or "pause_resume" not in report
                        or "resumed_at" in report["pause_resume"]
                    ):
                        raise RuntimeError("Replay paused outside the test scenario")
                    task_row = client.get(f"/api/lab/tasks/{task_id}")
                    task_row.raise_for_status()
                    if task_row.json()["status"] == "completed":
                        client.post(
                            f"/api/lab/stream/{rid}/resume", json={}
                        ).raise_for_status()
                        report["pause_resume"]["resumed_at"] = row["sent"]
                        time.sleep(1)
                        continue
                if row["status"] in ("publish_failed", "failed_integrity"):
                    raise RuntimeError("Replay stopped in " + row["status"])
                if (
                    args.restart_after_observations
                    and "recovery" not in report
                    and row["status"] == "publishing"
                    and row["sent"] >= args.restart_after_observations
                ):
                    services = ["feature-model", "alerts"]
                    taskmanager = "remote-taskmanager" if external_worker else "taskmanager"
                    failed_services = [taskmanager, *services]
                    if not external_worker:
                        services.insert(0, "taskmanager")
                    report["recovery"] = {
                        "killed": failed_services,
                        "elapsed_at_kill": samples[-1]["seconds"],
                        "sent_before_kill": row["sent"],
                        "processed_before_kill": row["processed"],
                    }
                    if external_worker:
                        subprocess.run(worker_control("stop"), check=True, timeout=45)
                    run(
                        compose + ["kill", "-s", "SIGKILL", *services],
                        folder / "fault.log",
                    )
                    run(
                        compose + ["up", "-d", "--no-build", "--no-deps", *services],
                        folder / "fault.log",
                    )
                    if external_worker:
                        start_worker()
                if row["status"] == "features_completed":
                    break
                time.sleep(1)
            else:
                raise TimeoutError("Capacity replay deadline reached")
        result = subprocess.run(
            compose
            + [
                "exec",
                "-T",
                "data-api",
                "python",
                "-c",
                DIAGNOSTIC,
                rid,
                str(len(expected)),
                json.dumps({key: row["day"] for key, row in feature_samples.items()}),
            ],
            capture_output=True,
            text=True,
            timeout=600,
        )
        if result.returncode:
            (folder / "diagnostic.log").write_text(result.stderr, encoding="utf-8")
            raise RuntimeError(f"Store verification failed: {result.stderr.strip()[-1000:]}")
        stores = json.loads(result.stdout)
        states = {r["day"]: r for r in stores.pop("states")}
        state_timing_keys = {"window_triggered_at_ns", "state_received_at_ns"}
        state_timings = [
            timing for row in states.values()
            if state_timing_keys <= (timing := row.get("timing", {})).keys()
            and all(timing[key] is not None for key in state_timing_keys)
        ]
        if state_timings:
            delays = [
                (timing["state_received_at_ns"] - timing["window_triggered_at_ns"]) / 1e6
                for timing in state_timings
            ]
            report["window_to_state_consumer_p95_ms"] = float(np.percentile(delays, 95))
            report["window_to_state_consumer_samples"] = len(state_timings)
        actual_features = {
            r["id"]: json.loads(r["payload"]) for r in stores.pop("feature_samples")
        }
        windows = stores.pop("feature_windows")
        timings = [w for w in windows if {"computed_ns", "consumed_ns"} <= w.keys()]
        if len(timings) > 1:
            first, last = timings[0], timings[-1]
            if last["computed_ns"] > first["computed_ns"]:
                report["flink_window_output_rate"] = (
                    sum(w["n"] for w in timings[1:])
                    * 1e9
                    / (last["computed_ns"] - first["computed_ns"])
                )
            report["feature_kafka_to_consumer_p95_ms"] = float(
                np.percentile(
                    [(w["consumed_ns"] - w["computed_ns"]) / 1e6 for w in timings],
                    95,
                )
            )
        report["stores"] = stores
        difference = (
            max(
                (
                    abs(states[d]["probabilities"][k] - expected[d]["probabilities"][k])
                    for d in expected
                    for k in expected[d]["probabilities"]
                ),
                default=0,
            )
            if expected.keys() == states.keys()
            else None
        )
        warnings = []
        for day, row in expected.items():
            if (
                row["state"] == "高压力"
                and row["probability"] >= 0.75
                and (
                    not warnings
                    or (date.fromisoformat(day) - date.fromisoformat(warnings[-1])).days
                    > 5
                )
            ):
                warnings.append(day)
        count = args.series * args.days
        report["checks"] = {
            "observations_and_features": stores["counts"]["observations"]
            == count
            == stores["counts"]["features"],
            "observation_feature_ids": stores["checksums"]["observations"]
            == stores["checksums"]["features"],
            "rolling_feature_samples": actual_features.keys() == feature_samples.keys()
            and all(
                (
                    actual_features[key][name] is None
                    if value is None
                    else actual_features[key][name] is not None
                    and bool(
                        np.isclose(
                            actual_features[key][name], value, rtol=1e-8, atol=1e-11
                        )
                    )
                )
                for key, row in feature_samples.items()
                for name, value in row.items()
                if name != "day"
            ),
            "state_days_and_probabilities": difference is not None
            and difference < 1e-8,
            "state_labels": states.keys() == expected.keys()
            and all(
                states[day]["state"] == row["state"] for day, row in expected.items()
            ),
            "warning_days": stores["warning_days"] == warnings,
            "columnar_states_and_alerts": stores["counts"]["states"] == len(expected)
            and stores["counts"]["alerts"] == len(warnings),
            "redis_current": stores["latest_day"] == max(expected),
            "outboxes_drained": not any(stores["pending"].values()),
        }
        if args.restart_after_observations:
            report["checks"]["fault_exercised"] = "recovery" in report
            if "recovery" in report:
                report["recovery"]["seconds_including_catchup"] = (
                    samples[-1]["seconds"] - report["recovery"]["elapsed_at_kill"]
                )
        if args.pause_after_observations:
            pause = report.get("pause_resume", {})
            report["checks"]["pause_resume_exercised"] = (
                0 < pause.get("resumed_at", 0) < count
            )
        report["max_probability_error"] = difference
        if args.profile_feature_consumer:
            run(compose + ["stop", "feature-model"], folder / "profile.log")
            stats = pstats.Stats(str(workspace / "reports/profile-features.prof"))
            entry = next(key for key in stats.stats if key[2] == "feature_group")
            stats.calc_callees()
            callees = stats.all_callees[entry]
            report["feature_consumer_profile"] = {
                "window_commit_total_seconds": stats.stats[entry][3],
                "direct_calls": [
                    {
                        "function": k[2],
                        "module": Path(k[0]).name,
                        "calls": v[1],
                        "inclusive_seconds": v[3],
                    }
                    for k, v in sorted(
                        callees.items(), key=lambda item: item[1][3], reverse=True
                    )
                    if v[3] >= 0.01
                ],
            }
    finally:
        done.set()
        if monitor is not None:
            monitor.join(timeout=16)
        report["steady"] = steady_measurement(
            report["samples"], args.minimum_steady_seconds
        )
        if args.sample_resources:
            try:
                oom_events = subprocess.check_output(
                    [
                        "docker",
                        "events",
                        "--since",
                        str(started_at),
                        "--until",
                        str(int(time.time())),
                        "--filter",
                        "event=oom",
                        "--filter",
                        "label=com.docker.compose.project=" + project,
                        "--format",
                        "{{json .}}",
                    ],
                    text=True,
                    timeout=6,
                )
                report["oom_events"] = [
                    json.loads(line).get("Actor", {}).get("Attributes", {}).get("name")
                    for line in oom_events.splitlines()
                ]
            except (subprocess.SubprocessError, ValueError):
                report["oom_events"] = None
        try:
            if worker_attempted:
                subprocess.run(worker_control("stop"), check=True, timeout=45)
                report["isolated_worker_removed"] = True
        finally:
            run(compose + ["down", "--volumes", "--timeout", "15"], folder / "stop.log")
            report["isolated_volumes_removed"] = True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--series", type=int, default=64)
    parser.add_argument("--days", type=int, default=1800)
    parser.add_argument("--warmup-days", type=int, default=0)
    parser.add_argument("--parquet-row-group-rows", type=int, default=0)
    parser.add_argument("--rate", type=int, default=5000, help="0 = unpaced")
    parser.add_argument("--kafka-batch-size", type=int, default=1)
    parser.add_argument(
        "--kafka-retention-mib", type=int, default=512,
        help="Kafka retention per partition inside this disposable benchmark",
    )
    parser.add_argument("--flink-buffer-timeout-ms", type=int, default=1)
    parser.add_argument("--flink-process-memory-mib", type=int, default=0)
    parser.add_argument(
        "--flink-keyed-parallelism", type=int, default=0,
        help="Asset and daily window task count; the Kafka source keeps its partition count",
    )
    parser.add_argument("--flink-parallel-days", action="store_true")
    parser.add_argument("--split-compiled-inference", action="store_true")
    parser.add_argument("--timeout", type=int, default=900)
    parser.add_argument("--minimum-steady-seconds", type=int, default=60)
    parser.add_argument("--require-target", action="store_true")
    parser.add_argument("--sample-resources", action="store_true")
    parser.add_argument("--profile-feature-consumer", action="store_true")
    parser.add_argument("--feature-transaction-windows", type=int, default=0)
    parser.add_argument("--compress-feature-windows", action="store_true")
    parser.add_argument("--external-materializer", action="store_true")
    parser.add_argument("--asset-partitions", type=int, default=1)
    parser.add_argument("--feature-writers", type=int, default=1)
    parser.add_argument("--feature-poll-windows", type=int, default=64)
    parser.add_argument("--feature-memory-mib", type=int, default=0)
    parser.add_argument(
        "--feature-writer-mode", choices=("process", "thread"), default="process"
    )
    parser.add_argument("--arrow-publisher", action="store_true")
    parser.add_argument("--parallel-publisher", action="store_true")
    parser.add_argument("--observation-lz4", action="store_true")
    parser.add_argument("--native-replay-kafka", action="store_true")
    parser.add_argument("--feature-lz4", action="store_true")
    parser.add_argument("--flink-feature-rowbinary", action="store_true")
    parser.add_argument("--direct-columnar", action="store_true")
    parser.add_argument("--columnar-rowbinary", action="store_true")
    parser.add_argument("--publisher-commit-rows", type=int, default=0)
    parser.add_argument("--restart-after-observations", type=int, default=0)
    parser.add_argument("--pause-after-observations", type=int, default=0)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--app-image", default="quantos-contest:local")
    parser.add_argument("--flink-image", default="quantos-flink:local")
    parser.add_argument("--remote-worker-control", type=Path)
    parser.add_argument("--remote-worker-overlay", type=Path)
    args = parser.parse_args()
    if (args.remote_worker_control is None) != (args.remote_worker_overlay is None):
        parser.error("remote-worker-control and remote-worker-overlay must be supplied together")
    if args.remote_worker_control and not (
        args.remote_worker_control.is_file() and args.remote_worker_overlay.is_file()
    ):
        parser.error("remote worker control and Compose overlay must exist")
    if not 8 <= args.series <= 4096 or not 200 <= args.days <= 30000:
        parser.error("series must be 8–4096 and days 200–30000")
    if args.warmup_days and not 20 <= args.warmup_days <= min(4000, args.days - 160):
        parser.error("warmup days must be 0 or select 20–4000 days within the scoring period")
    if args.parquet_row_group_rows and not 256 <= args.parquet_row_group_rows <= 32768:
        parser.error("Parquet row-group size must be 0 or between 256 and 32768")
    if args.rate and not 500 <= args.rate <= 1_000_000:
        parser.error("rate must be 0 or 500–1000000")
    if not 1 <= args.kafka_batch_size <= 128:
        parser.error("Kafka batch size must be 1–128")
    if not 512 <= args.kafka_retention_mib <= 32768:
        parser.error("Kafka retention must be 512–32768 MiB per partition")
    if not 1 <= args.flink_buffer_timeout_ms <= 100:
        parser.error("Flink network buffer timeout must be 1–100 ms")
    if args.flink_process_memory_mib and not 1024 <= args.flink_process_memory_mib <= 32768:
        parser.error("Flink process memory must be 0 (default) or 1024–32768 MiB")
    if not 0 <= args.feature_transaction_windows <= 64:
        parser.error("feature transaction windows must be 0–64")
    if not 1 <= args.asset_partitions <= 8:
        parser.error("asset partitions must be 1–8")
    if args.flink_keyed_parallelism and not args.asset_partitions <= args.flink_keyed_parallelism <= 32:
        parser.error("Flink keyed parallelism must be 0 or between asset partitions and 32")
    if args.flink_parallel_days and args.asset_partitions == 1:
        parser.error("parallel day windows require more than one asset partition")
    if args.split_compiled_inference and not (
        args.flink_parallel_days and args.parallel_publisher
    ):
        parser.error("split inference requires parallel day windows and parallel publishing")
    if args.parallel_publisher and args.asset_partitions == 1:
        parser.error("parallel publishing requires more than one observation partition")
    if args.observation_lz4 and not args.parallel_publisher:
        parser.error("observation LZ4 requires parallel publishing")
    if args.native_replay_kafka and not args.parallel_publisher:
        parser.error("native Kafka replay requires parallel publishing")
    if not 1 <= args.feature_writers <= 8:
        parser.error("feature writers must be 1–8")
    if not 16 <= args.feature_poll_windows <= 128:
        parser.error("feature poll windows must be 16–128")
    if args.feature_poll_windows != 64 and args.feature_writers == 1:
        parser.error("custom feature poll size requires parallel writers")
    if args.feature_memory_mib and not 450 <= args.feature_memory_mib <= 8192:
        parser.error("feature memory must be 0 (default) or 450–8192 MiB")
    if args.direct_columnar and args.feature_writers == 1:
        parser.error(
            "direct columnar persistence requires more than one feature writer"
        )
    if args.columnar_rowbinary and not (args.direct_columnar and args.parallel_publisher):
        parser.error("binary columnar writes require parallel publishing and direct columnar persistence")
    if args.flink_feature_rowbinary and not (args.columnar_rowbinary and args.split_compiled_inference):
        parser.error("Flink-packed RowBinary requires split inference and direct RowBinary storage")
    if args.publisher_commit_rows and not 500 <= args.publisher_commit_rows <= 16000:
        parser.error("publisher commit rows must be 0 or 500–16000")
    if args.timeout <= 0 or args.minimum_steady_seconds < 5:
        parser.error(
            "timeout must be positive and the steady duration at least 5 seconds"
        )
    if args.output.exists():
        parser.error("report already exists")
    if not 0 <= args.restart_after_observations < args.series * args.days:
        parser.error("fault must be disabled or triggered inside the input range")
    if not 0 <= args.pause_after_observations < args.series * args.days:
        parser.error("pause must be disabled or triggered inside the input range")
    if (
        args.restart_after_observations or args.pause_after_observations
    ) and args.require_target:
        parser.error("the clean throughput gate and fault tests must run separately")
    folder = ROOT / "tmp/capacity" / uuid.uuid4().hex[:10]
    report = {
        "scope": "synthetic daily fixtures; full contest Kafka/Flink/HMM/MySQL/ClickHouse/Redis stack",
        "runtime": platform.platform(),
        "synthetic": True,
        "paid_calls": 0,
        "series": args.series,
        "days": args.days,
        "parquet_row_group_rows": args.parquet_row_group_rows or None,
        "observations": args.series * args.days,
        "requested_rate": args.rate,
        "minimum_steady_seconds": args.minimum_steady_seconds,
        "kafka_batch_size": args.kafka_batch_size,
        "kafka_retention_mib": args.kafka_retention_mib,
        "flink_buffer_timeout_ms": args.flink_buffer_timeout_ms,
        "flink_parallel_days": args.flink_parallel_days,
        "flink_keyed_parallelism": args.flink_keyed_parallelism or args.asset_partitions,
        "split_compiled_inference": args.split_compiled_inference,
        "flink_process_memory_mib": args.flink_process_memory_mib
        or (1024 + 256 * args.asset_partitions if args.asset_partitions > 1 else 1024),
        "feature_transaction_windows": args.feature_transaction_windows or 16,
        "compress_feature_windows": args.compress_feature_windows,
        "external_materializer": args.external_materializer,
        "asset_partitions": args.asset_partitions,
        "feature_writers": args.feature_writers,
        "feature_poll_windows": args.feature_poll_windows,
        "feature_writer_mode": args.feature_writer_mode,
        "arrow_publisher": args.arrow_publisher or args.parallel_publisher,
        "parallel_publisher": args.parallel_publisher,
        "observation_compression": "lz4" if args.observation_lz4 else "gzip",
        "native_replay_kafka": args.native_replay_kafka,
        "feature_compression": "lz4" if args.feature_lz4 else "none",
        "direct_columnar": args.direct_columnar,
        "columnar_rowbinary": args.columnar_rowbinary,
        "flink_feature_rowbinary": args.flink_feature_rowbinary,
        "publisher_commit_rows": args.publisher_commit_rows
        or (4000 if args.parallel_publisher else 2000),
        "samples": [],
        "checks": {},
    }

    def stop_benchmark(signum, _frame):
        raise KeyboardInterrupt(signal.Signals(signum).name)

    previous_handler = signal.signal(signal.SIGTERM, stop_benchmark)
    try:
        benchmark(args, report, folder)
    except KeyboardInterrupt as error:
        report["error"] = f"Benchmark interrupted: {error}".rstrip(": ")
    except Exception as error:
        report["error"] = f"{type(error).__name__}: {error}"
    finally:
        signal.signal(signal.SIGTERM, previous_handler)
        steady = report.get("steady", {})
        report["correctness_passed"] = bool(report["checks"]) and all(
            report["checks"].values()
        )
        report["sustained_target_met"] = (
            "error" not in report
            and not args.restart_after_observations
            and not args.pause_after_observations
            and not args.profile_feature_consumer
            and (not args.sample_resources or report.get("oom_events") == [])
            and report["correctness_passed"]
            and steady.get("evaluated", False)
            and steady["seconds"] >= 60
            and steady["minimum_five_second_sent_rate"] > 100000
            and steady["minimum_five_second_processed_rate"] > 100000
            and steady["feature_backlog_growth"] <= args.series
        )
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
        print(
            json.dumps(
                {
                    k: v
                    for k, v in report.items()
                    if k not in ("samples", "stores", "resource_samples")
                },
                indent=2,
                ensure_ascii=False,
            )
        )
        if report.get("isolated_volumes_removed") and "error" not in report:
            shutil.rmtree(folder)
    if not report["correctness_passed"] or "error" in report:
        return 1
    return 2 if args.require_target and not report["sustained_target_met"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
