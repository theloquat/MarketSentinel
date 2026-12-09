"""Isolate deterministic input failures without skipping transient storage failures."""

from datetime import date
from math import isfinite

import orjson


class InvalidReplayData(ValueError):
    def __init__(self, reason, offset=None):
        super().__init__(reason, offset)
        self.reason = reason
        self.offset = offset

    def __str__(self):
        return self.reason


def decode_message(payload):
    try:
        return orjson.loads(payload)
    except orjson.JSONDecodeError:
        return payload[:4096]


def checked_run(message, role):
    value = message.value
    key = "stream_run_id" if role == "features" else "run_id"
    if not isinstance(value, dict):
        raise InvalidReplayData("Invalid replay message JSON object")
    rid = value.get(key)
    if not isinstance(rid, str) or not 1 <= len(rid) <= 40:
        raise InvalidReplayData("Missing or invalid replay run ID")
    try:
        if date.fromisoformat(value["day"]).isoformat() != value["day"]:
            raise ValueError()
    except (ValueError, KeyError, TypeError):
        raise InvalidReplayData("Invalid replay window date") from None
    if role == "features":
        if not isinstance(value.get("features"), list) and "feature_rowbinary_v1" not in value:
            raise InvalidReplayData("Missing feature window")
    else:
        probability = value.get("probability")
        if (
            not isinstance(value.get("state"), str)
            or type(probability) not in (int, float)
            or not 0 <= probability <= 1
            or not isinstance(value.get("timing", {}), dict)
        ):
            raise InvalidReplayData("Invalid compiled state")
    return rid


def consume_partition(messages, role, process, reject):
    """Use the existing microbatch fast path; isolate a bad offset only on failure."""
    if not messages:
        return
    try:
        for message in messages:
            checked_run(message, role)
        process(messages)
    except InvalidReplayData as batch_error:
        for message in messages:
            if message.offset == batch_error.offset:
                reject(message, batch_error)
                continue
            try:
                checked_run(message, role)
                process([message])
            except InvalidReplayData as exc:
                reject(message, exc)


def feature_progress(spec, days, observations):
    expected_days, expected_rows = spec["expected_days"], spec["input_records"]
    if (
        days > expected_days
        or observations > expected_rows
        or (days == expected_days and observations != expected_rows)
    ):
        raise InvalidReplayData("Committed feature counts do not match the run manifest")
    return days == expected_days and observations == expected_rows


def finite_feature(value):
    return type(value) in (int, float) and isfinite(value)
