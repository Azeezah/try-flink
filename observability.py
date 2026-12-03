"""Read-only, low-overhead data collection for the local Flink dashboards."""

from __future__ import annotations

import json
import math
import re
import time
import threading
import sqlite3
from functools import lru_cache
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

from window_audit import read_minute, read_minute_bounds
from traffic_metrics import HEADER, RECORD, read_recent


ROOT = Path(__file__).resolve().parent
FLINK_URL = "http://127.0.0.1:8081"
FAKEDB_URL = "http://127.0.0.1:8090"
REDPANDA_METRICS_URL = "http://127.0.0.1:19644/public_metrics"
TOPIC = "youtube-clicks"

EXECUTION_METRICS = ("numRecordsInPerSecond", "numRecordsOutPerSecond", "busyTimeMsPerSecond",
                     "idleTimeMsPerSecond", "backPressuredTimeMsPerSecond",
                     "buffers.inputQueueSize", "buffers.outputQueueSize",
                     "buffers.inputQueueLength", "buffers.outputQueueLength")
WINDOW_METRICS = ("currentInputWatermark", "currentOutputWatermark", "currentEmitEventTimeLag",
                  "watermarkLag", "activeVideoWindows", "lateAccepted")
WORKER_METRICS = ("Status.JVM.CPU.Load", "Status.JVM.Memory.Heap.Used", "Status.JVM.Memory.Heap.Max")

_PROM_SAMPLE = re.compile(
    r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+'
    r'([-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?|NaN|[+-]?Inf)'
)
_PROM_LABEL = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"])*)"')


def _get_json(url: str, timeout: float = 0.7):
    try:
        with urlopen(url, timeout=timeout) as response:
            return json.loads(response.read().decode("utf-8")), None
    except (HTTPError, URLError, TimeoutError, OSError, ValueError) as error:
        return None, str(error)


def _get_text(url: str, timeout: float = 0.7):
    try:
        with urlopen(url, timeout=timeout) as response:
            return response.read().decode("utf-8", errors="replace"), None
    except (HTTPError, URLError, TimeoutError, OSError) as error:
        return None, str(error)


def _number(value):
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def _fetch_fake_db():
    data, error = _get_json(FAKEDB_URL + "/metrics")
    if data is None:
        return {"available": False, "error": error}
    return {"available": True, **data}


def _traffic_history():
    payload = read_recent(ROOT / ".traffic-metrics.bin", limit=900)
    samples = []
    for offset in range(len(HEADER), len(payload) - RECORD.size + 1, RECORD.size):
        wall_time, expected, attempted, acked, errors = RECORD.unpack_from(payload, offset)
        samples.append({
            "time": wall_time,
            "expected": expected,
            "attempted": attempted,
            "acked": acked,
            "errors": errors,
        })
    return samples


def _parse_metric_items(items):
    parsed = []
    for item in items if isinstance(items, list) else []:
        if not isinstance(item, dict):
            continue
        value = _number(item.get("value"))
        if value is not None:
            parsed.append({"id": str(item.get("id", "")), "value": value})
    return parsed


def _metric_suffix(metric_id: str):
    return metric_id.rsplit(".", 1)[-1].split("{", 1)[0]


def _pick_metric(items, *names):
    wanted = {name.casefold() for name in names}
    for item in items:
        if item["id"] in names:
            return item["value"]
    for item in items:
        metric_id = item["id"]
        suffix = _metric_suffix(metric_id).casefold()
        if suffix in wanted or any(metric_id.casefold().endswith(name.casefold()) for name in names):
            return item["value"]
    return None


@lru_cache(maxsize=512)
def _metric_ids(url, wanted, interval):
    catalog, _ = _get_json(url)
    return tuple(item["id"] for item in catalog or []
                 if isinstance(item, dict) and "id" in item
                 and any(item["id"] == name or item["id"].endswith("." + name) for name in wanted))


def _get_flink_metrics(url, names):
    # REST accepts exact metric IDs. Operator names prefix many subtask metrics.
    ids = _metric_ids(url, names, int(time.monotonic() // 5))
    if not ids:
        return []
    query = urlencode({"get": ",".join(ids)})
    payload, _ = _get_json(f"{url}?{query}")
    return _parse_metric_items(payload)


@lru_cache(maxsize=256)
def _cached_metadata(url, second):
    return _get_json(url)


def _metadata(url):
    return _cached_metadata(url, int(time.monotonic()))


def _flink_snapshot(view):
    overview, error = _metadata(f"{FLINK_URL}/overview")
    if overview is None:
        return {"available": False, "error": error, "job": None, "vertices": []}

    jobs_data, jobs_error = _metadata(f"{FLINK_URL}/jobs/overview")
    jobs = jobs_data.get("jobs", []) if isinstance(jobs_data, dict) else []
    candidates = [job for job in jobs if job.get("name") == "clicks-per-minute"]
    active_job = max(candidates, key=lambda job: (job.get("state") == "RUNNING",
                     job.get("start-time", 0)), default=None)
    if active_job is None:
        return {
            "available": True,
            "error": jobs_error,
            "cluster": overview,
            "job": None,
            "vertices": [],
            "checkpoints": None,
            "checkpoint_config": None,
            "exceptions": [],
        }

    job_id = active_job.get("jid")
    details, detail_error = _metadata(f"{FLINK_URL}/jobs/{job_id}")
    details = details if isinstance(details, dict) else {}
    vertices = []
    window_view = view == "windowing"

    plan = details.get("plan") or {}
    upstream = {node["id"]: [edge["id"] for edge in node.get("inputs", [])]
                for node in plan.get("nodes", [])} if isinstance(plan, dict) else {}
    for raw_vertex in details.get("vertices", []):
        if view == "application" and "Clicks per video per minute" not in raw_vertex.get("name", ""):
            continue
        vertex_id = raw_vertex.get("id")
        parallelism = int(raw_vertex.get("parallelism") or 1)
        vertex = {
            "id": vertex_id,
            "name": raw_vertex.get("name", "Unnamed operator"),
            "parallelism": parallelism,
            "status": raw_vertex.get("status", "UNKNOWN"),
            "inputs": upstream.get(vertex_id, []),
            "subtasks": [],
        }
        if view != "fault-tolerance" and vertex_id:
            subtasks_data, _ = _metadata(f"{FLINK_URL}/jobs/{job_id}/vertices/{vertex_id}")
            listed = subtasks_data.get("subtasks", []) if isinstance(subtasks_data, dict) else []
            indices = [int(task.get("subtask", index)) for index, task in enumerate(listed)]
            if not indices:
                indices = list(range(max(1, parallelism)))
            for index in indices:
                metrics_url = f"{FLINK_URL}/jobs/{job_id}/vertices/{vertex_id}/subtasks/{index}/metrics"
                if view == "application":
                    metric = _get_flink_metrics(metrics_url, ("clicksInFiredWindows",))
                    vertex["subtasks"].append({"clicks": _pick_metric(metric, "clicksInFiredWindows")})
                    continue
                metrics = _get_flink_metrics(metrics_url, WINDOW_METRICS if window_view else EXECUTION_METRICS)
                task_info = next(
                    (task for task in listed if int(task.get("subtask", -1)) == index),
                    {},
                )
                task = {
                    "subtask": index,
                    "status": task_info.get("status", "UNKNOWN"),
                    "host": task_info.get("host"),
                }
                if window_view:
                    task.update(
                        input_watermark_ms=_pick_metric(metrics, "currentInputWatermark"),
                        output_watermark_ms=_pick_metric(metrics, "currentOutputWatermark"),
                        event_time_lag_ms=_pick_metric(metrics, "currentEmitEventTimeLag"),
                        watermark_lag_ms=_pick_metric(metrics, "watermarkLag"),
                        active_windows=_pick_metric(metrics, "activeVideoWindows"),
                        late_accepted=_pick_metric(metrics, "lateAccepted"),
                    )
                else:
                    operators = {}
                    for item in metrics:
                        operator, sep, metric = item["id"].rpartition(".")
                        if sep and metric in ("numRecordsInPerSecond", "numRecordsOutPerSecond"):
                            operators.setdefault(operator, {})[metric] = item["value"]
                    task.update(
                        operators=operators,
                        records_in_per_second=_pick_metric(metrics, "numRecordsInPerSecond"),
                        records_out_per_second=_pick_metric(metrics, "numRecordsOutPerSecond"),
                        busy_ms_per_second=_pick_metric(metrics, "busyTimeMsPerSecond"),
                        idle_ms_per_second=_pick_metric(metrics, "idleTimeMsPerSecond"),
                        backpressured_ms_per_second=_pick_metric(metrics, "backPressuredTimeMsPerSecond"),
                        input_queue_bytes=_pick_metric(metrics, "buffers.inputQueueSize"),
                        output_queue_bytes=_pick_metric(metrics, "buffers.outputQueueSize"),
                        input_queue_buffers=_pick_metric(metrics, "buffers.inputQueueLength"),
                        output_queue_buffers=_pick_metric(metrics, "buffers.outputQueueLength"),
                    )
                vertex["subtasks"].append(task)
        vertices.append(vertex)

    checkpoints = checkpoint_config = None
    checkpoint_disabled = False
    if view == "fault-tolerance":
        checkpoints, _ = _get_json(f"{FLINK_URL}/jobs/{job_id}/checkpoints")
        checkpoint_config, config_error = _get_json(f"{FLINK_URL}/jobs/{job_id}/checkpoints/config")
        checkpoint_disabled = bool(config_error and "404" in config_error)
        if not isinstance(checkpoints, dict):
            checkpoints = None
        if not isinstance(checkpoint_config, dict):
            checkpoint_config = None

    exceptions = []
    if view == "fault-tolerance":
        exception_data, _ = _get_json(f"{FLINK_URL}/jobs/{job_id}/exceptions")
        if isinstance(exception_data, dict):
            exceptions = (exception_data.get("all-exceptions") or [])[:5]

    source_pending = None
    if exceptions and view == "fault-tolerance" and active_job.get("state") == "RUNNING":
        pending = []
        for vertex in vertices:
            if "source" in vertex["name"].lower():
                for idx in range(vertex["parallelism"]):
                    url = f"{FLINK_URL}/jobs/{job_id}/vertices/{vertex['id']}/subtasks/{idx}/metrics"
                    pending.append(_pick_metric(_get_flink_metrics(url, ("pendingRecords",)), "pendingRecords"))
        if pending and all(v is not None and v >= 0 for v in pending):
            source_pending = sum(pending)
    workers = []
    if view == "flink":
        managers, _ = _metadata(f"{FLINK_URL}/taskmanagers")
        for worker in (managers or {}).get("taskmanagers", []):
            url = f"{FLINK_URL}/taskmanagers/{worker['id']}/metrics"
            metrics = _get_flink_metrics(url, WORKER_METRICS)
            workers.append({"id": worker["id"], "cpu": _pick_metric(metrics, WORKER_METRICS[0]),
                            "used": _pick_metric(metrics, WORKER_METRICS[1]),
                            "max": _pick_metric(metrics, WORKER_METRICS[2])})
    restart_metrics = []
    if view == "fault-tolerance":
        restart_metrics = _get_flink_metrics(f"{FLINK_URL}/jobs/{job_id}/metrics", ("numRestarts", "restartingTimeTotal"))
    job = {
        "id": job_id,
        "name": active_job.get("name"),
        "state": active_job.get("state", "UNKNOWN"),
        "start_time": active_job.get("start-time"),
        "duration_ms": active_job.get("duration"),
        "restarts": _pick_metric(restart_metrics, "numRestarts"),
        "source_pending": source_pending,
        "restarting_ms": _pick_metric(restart_metrics, "restartingTimeTotal"),
        "detail_error": detail_error,
    }
    return {
        "available": True,
        "cluster": overview,
        "job": job,
        "plan": plan,
        "vertices": vertices,
        "workers": workers,
        "checkpoints": checkpoints,
        "checkpoint_config": checkpoint_config,
        "checkpoint_disabled": checkpoint_disabled,
        "exceptions": exceptions,
    }


def _prometheus_samples(text: str):
    samples = []
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        match = _PROM_SAMPLE.match(line)
        if not match:
            continue
        metric_name, label_text, value_text = match.groups()
        value = _number(value_text)
        if value is None:
            continue
        labels = {key: value.replace('\\"', '"').replace('\\\\', '\\') for key, value in _PROM_LABEL.findall(label_text or "")}
        samples.append({"name": metric_name, "labels": labels, "value": value})
    return samples


GROUP = "flink-analysis-group"
_broker_lock = threading.Lock()
_previous_broker_sample = None
_consumer = None
_commits = {}
_commits_at = 0.0


def _committed_offsets(partitions):
    # Query the group's offsets without subscribing, joining the group or consuming.
    global _consumer, _commits, _commits_at
    if not partitions:
        return {}
    now = time.monotonic()
    if now - _commits_at >= 1 or set(_commits) != set(partitions):
        from confluent_kafka import Consumer, TopicPartition, KafkaException
        _commits = dict.fromkeys(partitions)
        try:
            if _consumer is None:
                _consumer = Consumer({"bootstrap.servers": "127.0.0.1:19092", "group.id": GROUP,
                                      "enable.auto.commit": False})
            offsets = _consumer.committed([TopicPartition(TOPIC, p) for p in partitions], timeout=0.5)
            _commits.update({tp.partition: tp.offset for tp in offsets if not tp.error and tp.offset >= 0})
        except KafkaException:
            pass
        _commits_at = time.monotonic()
    return _commits


def _redpanda_snapshot():
    global _previous_broker_sample
    payload, error = _get_text(REDPANDA_METRICS_URL)
    if payload is None:
        return {"available": False, "error": error, "partitions": []}
    ends, commits = {}, {}
    ingress = None
    for sample in _prometheus_samples(payload):
        name, labels, value = sample["name"], sample["labels"], sample["value"]
        if name == "redpanda_kafka_request_bytes_total" and labels.get("redpanda_request") == "produce":
            ingress = (ingress or 0) + value
        part = labels.get("redpanda_partition", labels.get("partition"))
        if labels.get("redpanda_topic", labels.get("topic")) != TOPIC or part is None:
            continue
        part = int(part)
        if name == "redpanda_kafka_max_offset":
            ends[part] = int(value)
        elif name == "redpanda_kafka_consumer_group_committed_offset" and labels.get("redpanda_group", labels.get("group")) == GROUP:
            commits[part] = int(value)
    with _broker_lock:
        if set(ends) - commits.keys():
            commits = {**_committed_offsets(ends), **commits}
        now = time.monotonic()
        previous = _previous_broker_sample
        _previous_broker_sample = (now, ingress, ends)
    def rate(current, old):
        if current is None or old is None or current < old or not previous or now <= previous[0]:
            return None
        return (current - old) / (now - previous[0])
    rows = []
    for part, end in sorted(ends.items()):
        committed = commits.get(part)
        rows.append({"partition": part, "high_watermark": end, "committed_offset": committed,
                     "lag": max(0, end - committed) if committed is not None else None,
                     "rate": rate(end, previous[2].get(part) if previous else None)})
    rates = [row["rate"] for row in rows]
    return {"available": True, "partitions": rows,
            "records_produced_per_second": sum(rates) if rates and None not in rates else None,
            "broker_ingress_bytes_per_second": rate(ingress, previous[1] if previous else None)}


def _comparison(minute):
    path = ROOT / ".click-audit.sqlite"
    endpoint = FAKEDB_URL + "/audit?"
    actual, error = _get_json(endpoint + ("closed=1" if minute is None else urlencode({"minute": minute})))
    actual = actual or {}
    watermark = actual.get("watermark_ms")
    before = (watermark + 1) // 60000 * 60000 - 60000 if watermark is not None else None
    try:
        expected = read_minute(path, minute, before)
        if minute is None and expected.get("minute") is None:
            expected = read_minute(path)
        same_run = expected.get("run") == actual.get("run")
        if minute is None:
            choices = [expected.get("minute"), actual.get("minute") if same_run else None]
            minute = max((m for m in choices if m is not None), default=None)
        if minute is not None and expected.get("minute") != minute:
            expected = read_minute(path, minute)
    except sqlite3.OperationalError as exc:
        return {"message": f"Simulator audit unavailable ({exc})", "rows": []}
    if not expected.get("run"):
        return {"message": "Waiting for an instrumented simulator run.", "rows": []}
    if minute is not None and minute != actual.get("minute"):
        actual, error = _get_json(endpoint + urlencode({"minute": minute}))
        actual = actual or {}
    same_run = actual.get("run") == expected["run"]
    watermark = actual.get("watermark_ms") if same_run else None
    sink_closed = minute is not None and watermark is not None and watermark >= minute + 59999
    closed = sink_closed and expected["input_complete"]
    inputs = {r["video"]: r for r in expected["rows"]}
    outputs = {r["video"]: r for r in actual.get("rows", [])} if same_run else {}
    rows = []
    for video in sorted(inputs.keys() | outputs.keys()):
        source, sink = inputs.get(video, {}), outputs.get(video, {})
        sent, dropped, received = source.get("clicks", 0), sink.get("late", 0), sink.get("clicks", 0)
        wanted, writes = sent - dropped, sink.get("outputs", 0)
        if not same_run:
            status = "Awaiting sink"
        elif not sink_closed:
            status = "Open"
        elif not closed:
            status = "Awaiting deliveries"
        elif writes > 1:
            status = "Duplicate output"
        elif dropped > sent:
            status = "Unexpected late drop"
        elif wanted > 0 and writes == 0:
            status = "Missing output"
        elif wanted == 0 and writes:
            status = "Unexpected output"
        elif wanted != received:
            status = "Count mismatch"
        elif (source.get("fingerprint") is not None and sink.get("fingerprint") is not None
              and source["fingerprint"] != sink["fingerprint"]):
            status = "Event IDs differ"
        else:
            status = "Matched"
        rows.append({"video": video, "sent": sent, "late": dropped if same_run else None,
                     "expected": wanted if same_run else None, "actual": received if same_run else None,
                     "writes": writes if same_run else None, "status": status,
                     "convergence_ms": max(0, sink["last_ms"] - source["last_ms"])
                         if status == "Matched" and source and sink else None})
    return {"run": expected["run"], "minute": minute, "closed": closed, "rows": rows,
            "minute_bounds": read_minute_bounds(path),
            "comparable": same_run, "message": (f"FakeDB audit unavailable ({error})" if error else
            "Waiting for this run at FakeDB." if not same_run else
            "Sink watermark passed the end of this minute." if closed else
            "Waiting for all delivery callbacks for this minute." if sink_closed else
            "Window open. Waiting for the sink watermark to pass the end of this minute.")}


def dashboard_snapshot(name, minute=None):
    data = {"sampled_at": time.time()}
    if name in ("application", "correctness"):
        comparison = _comparison(minute)
        if name == "application":
            fields = ("video", "sent", "actual", "writes")
            comparison["rows"] = [{field: row[field] for field in fields} for row in comparison["rows"]]
        data["comparison"] = comparison
    if name == "application":
        windows = _flink_snapshot("application")
        emitted = [t["clicks"] for v in windows["vertices"] for t in v["subtasks"]]
        data.update(traffic=_traffic_history(), fake_db=_fetch_fake_db(),
                    fired_clicks=sum(emitted) if emitted and None not in emitted else None)
    elif name == "kafka":
        data["broker"] = _redpanda_snapshot()
    elif name in ("flink", "windowing", "fault-tolerance"):
        data["flink"] = _flink_snapshot(name)
        if name == "windowing":
            data["fake_db"] = _fetch_fake_db()
    elif name != "correctness":
        raise KeyError(name)
    return data
