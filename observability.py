"""Read-only, low-overhead data collection for the local Flink dashboards."""

from __future__ import annotations

import json
import math
import re
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

from traffic_metrics import HEADER, RECORD, read_recent


ROOT = Path(__file__).resolve().parent
FLINK_URL = "http://127.0.0.1:8081"
FAKEDB_URL = "http://127.0.0.1:8090/metrics"
REDPANDA_METRICS_URL = "http://127.0.0.1:19644/public_metrics"
TOPIC = "youtube-clicks"

METRIC_NAMES = (
    "numRecordsInPerSecond",
    "numRecordsOutPerSecond",
    "numRecordsIn",
    "numRecordsOut",
    "busyTimeMsPerSecond",
    "idleTimeMsPerSecond",
    "backPressuredTimeMsPerSecond",
    "currentInputWatermark",
    "currentOutputWatermark",
    "currentEmitEventTimeLag",
    "watermarkLag",
    "sourceIdleTime",
    "pendingRecords",
    "currentOffsets",
    "currentOffset",
    "Status.JVM.CPU.Load",
    "Status.JVM.Memory.Heap.Used",
    "Status.JVM.Memory.Heap.Max",
)

_PROM_SAMPLE = re.compile(
    r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+'
    r'([-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?|NaN|[+-]?Inf)'
)
_PROM_LABEL = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"])*)"')
_PARTITION_LABEL = re.compile(r'(?:^|[.,{ ])partition[=.:]"?([0-9]+)', re.I)
_TOPIC_LABEL = re.compile(r'(?:^|[.,{ ])topic[=.:]"?([^,}.]+)', re.I)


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
    data, error = _get_json(FAKEDB_URL)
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
        metric_id = item["id"]
        suffix = _metric_suffix(metric_id).casefold()
        if suffix in wanted or any(metric_id.casefold().endswith(name.casefold()) for name in names):
            return item["value"]
    return None


def _partition_identity(metric_id: str):
    partition_match = _PARTITION_LABEL.search(metric_id)
    if not partition_match:
        return None
    topic_match = _TOPIC_LABEL.search(metric_id)
    return {
        "partition": int(partition_match.group(1)),
        "topic": topic_match.group(1).strip('"') if topic_match else TOPIC,
    }


def _get_flink_metrics(url: str):
    query = urlencode({"get": ",".join(METRIC_NAMES)})
    payload, _ = _get_json(f"{url}?{query}")
    if payload is None:
        return []
    return _parse_metric_items(payload)


def _flink_snapshot(include_subtasks: bool = True, include_checkpoints: bool = False):
    overview, error = _get_json(f"{FLINK_URL}/overview")
    if overview is None:
        return {"available": False, "error": error, "job": None, "vertices": []}

    jobs_data, jobs_error = _get_json(f"{FLINK_URL}/jobs/overview")
    jobs = jobs_data.get("jobs", []) if isinstance(jobs_data, dict) else []
    active_job = next(
        (job for job in jobs if job.get("name") == "clicks-per-minute" and job.get("state") not in ("FINISHED", "CANCELED")),
        None,
    )
    if active_job is None:
        active_job = next((job for job in jobs if job.get("name") == "clicks-per-minute"), None)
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
    details, detail_error = _get_json(f"{FLINK_URL}/jobs/{job_id}")
    details = details if isinstance(details, dict) else {}
    vertices = []
    offset_samples = []

    for raw_vertex in details.get("vertices", []):
        vertex_id = raw_vertex.get("id")
        parallelism = int(raw_vertex.get("parallelism") or 1)
        vertex = {
            "id": vertex_id,
            "name": raw_vertex.get("name", "Unnamed operator"),
            "parallelism": parallelism,
            "status": raw_vertex.get("status", "UNKNOWN"),
            "subtasks": [],
        }
        if include_subtasks and vertex_id:
            subtasks_data, _ = _get_json(f"{FLINK_URL}/jobs/{job_id}/vertices/{vertex_id}/subtasks")
            listed = subtasks_data.get("subtasks", []) if isinstance(subtasks_data, dict) else []
            indices = [int(task.get("subtask", index)) for index, task in enumerate(listed)]
            if not indices:
                indices = list(range(max(1, parallelism)))
            for index in indices:
                metrics_url = f"{FLINK_URL}/jobs/{job_id}/vertices/{vertex_id}/subtasks/{index}/metrics"
                metrics = _get_flink_metrics(metrics_url)
                task_info = next(
                    (task for task in listed if int(task.get("subtask", -1)) == index),
                    {},
                )
                task = {
                    "subtask": index,
                    "status": task_info.get("status", "UNKNOWN"),
                    "host": task_info.get("host"),
                    "records_in_per_second": _pick_metric(metrics, "numRecordsInPerSecond"),
                    "records_out_per_second": _pick_metric(metrics, "numRecordsOutPerSecond"),
                    "records_in": _pick_metric(metrics, "numRecordsIn"),
                    "records_out": _pick_metric(metrics, "numRecordsOut"),
                    "busy_ms_per_second": _pick_metric(metrics, "busyTimeMsPerSecond"),
                    "idle_ms_per_second": _pick_metric(metrics, "idleTimeMsPerSecond"),
                    "backpressured_ms_per_second": _pick_metric(metrics, "backPressuredTimeMsPerSecond"),
                    "input_watermark_ms": _pick_metric(metrics, "currentInputWatermark"),
                    "output_watermark_ms": _pick_metric(metrics, "currentOutputWatermark"),
                    "event_time_lag_ms": _pick_metric(metrics, "currentEmitEventTimeLag"),
                    "watermark_lag_ms": _pick_metric(metrics, "watermarkLag"),
                    "pending_records": _pick_metric(metrics, "pendingRecords"),
                    "cpu_load": _pick_metric(metrics, "Status.JVM.CPU.Load"),
                    "heap_used_bytes": _pick_metric(metrics, "Status.JVM.Memory.Heap.Used"),
                    "heap_max_bytes": _pick_metric(metrics, "Status.JVM.Memory.Heap.Max"),
                }
                task_offsets = {}
                task_pending = {}
                for metric in metrics:
                    if _metric_suffix(metric["id"]).casefold() in {"currentoffset", "currentoffsets"}:
                        identity = _partition_identity(metric["id"])
                        if identity and identity["topic"] == TOPIC:
                            task_offsets[identity["partition"]] = identity
                            task["_offset_" + str(identity["partition"])] = metric["value"]
                    elif _metric_suffix(metric["id"]).casefold() == "pendingrecords":
                        identity = _partition_identity(metric["id"])
                        if identity and identity["topic"] == TOPIC:
                            task_pending[identity["partition"]] = metric["value"]
                for partition, identity in task_offsets.items():
                    offset_samples.append({
                        **identity,
                        "current_offset": task.pop("_offset_" + str(partition)),
                        "pending_records": task_pending.get(partition),
                    })
                vertex["subtasks"].append(task)
        vertices.append(vertex)

    checkpoints = checkpoint_config = None
    if include_checkpoints:
        checkpoints, _ = _get_json(f"{FLINK_URL}/jobs/{job_id}/checkpoints")
        checkpoint_config, _ = _get_json(f"{FLINK_URL}/jobs/{job_id}/checkpoints/config")
        if not isinstance(checkpoints, dict):
            checkpoints = None
        if not isinstance(checkpoint_config, dict):
            checkpoint_config = None

    exceptions = []
    if include_checkpoints:
        exception_data, _ = _get_json(f"{FLINK_URL}/jobs/{job_id}/exceptions")
        if isinstance(exception_data, dict):
            exceptions = (exception_data.get("all-exceptions") or [])[:5]

    job = {
        "id": job_id,
        "name": active_job.get("name"),
        "state": active_job.get("state", "UNKNOWN"),
        "start_time": active_job.get("start-time"),
        "duration_ms": active_job.get("duration"),
        "restarts": details.get("numRestarts", details.get("restartCount")),
        "detail_error": detail_error,
    }
    return {
        "available": True,
        "cluster": overview,
        "job": job,
        "vertices": vertices,
        "source_offsets": offset_samples,
        "checkpoints": checkpoints,
        "checkpoint_config": checkpoint_config,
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


_previous_broker_sample = None


def _redpanda_snapshot(flink: dict):
    global _previous_broker_sample
    text, error = _get_text(REDPANDA_METRICS_URL)
    if text is None:
        partitions = [
            {
                "partition": item["partition"],
                "high_watermark": None,
                "current_offset": item.get("current_offset"),
                "lag": item.get("pending_records"),
                "pending_records": item.get("pending_records"),
                "committed_offset": None,
            }
            for item in flink.get("source_offsets", [])
            if item.get("topic") == TOPIC
        ]
        return {"available": False, "error": error, "partitions": partitions, "broker_ingress_bytes_per_second": None}

    samples = _prometheus_samples(text)
    produced_total = 0.0
    ingress_total = 0.0
    produced_seen = ingress_seen = False
    end_offsets = {}
    group_offsets = {}
    for sample in samples:
        name = sample["name"]
        labels = sample["labels"]
        topic = labels.get("redpanda_topic", labels.get("topic"))
        if topic and topic != TOPIC:
            continue
        if name.endswith("records_produced_total"):
            produced_seen = True
            produced_total += sample["value"]
        elif name.endswith("request_bytes_total"):
            request_type = labels.get("redpanda_request", labels.get("request", "produce"))
            if request_type == "produce":
                ingress_seen = True
                ingress_total += sample["value"]
        elif name.endswith("kafka_rpc_received_bytes"):
            ingress_seen = True
            ingress_total += sample["value"]
        elif name.endswith("kafka_max_offset"):
            partition = labels.get("redpanda_partition", labels.get("partition"))
            if partition is not None:
                end_offsets[int(partition)] = sample["value"]
        elif name.endswith("consumer_group_committed_offset"):
            partition = labels.get("partition", labels.get("redpanda_partition"))
            if partition is not None:
                group_offsets[int(partition)] = sample["value"]

    now = time.time()
    ingress_rate = produced_rate = None
    if _previous_broker_sample:
        elapsed = now - _previous_broker_sample["time"]
        if elapsed > 0:
            if ingress_seen and _previous_broker_sample["ingress"] is not None:
                ingress_rate = max(0.0, ingress_total - _previous_broker_sample["ingress"]) / elapsed
            if produced_seen and _previous_broker_sample["produced"] is not None:
                produced_rate = max(0.0, produced_total - _previous_broker_sample["produced"]) / elapsed
    _previous_broker_sample = {
        "time": now,
        "ingress": ingress_total if ingress_seen else None,
        "produced": produced_total if produced_seen else None,
    }

    current_offsets = {
        int(item["partition"]): item["current_offset"]
        for item in flink.get("source_offsets", [])
        if item.get("topic") == TOPIC
    }
    pending_by_partition = {
        int(item["partition"]): item.get("pending_records")
        for item in flink.get("source_offsets", [])
        if item.get("topic") == TOPIC
    }
    partitions = []
    for partition in sorted(set(end_offsets) | set(current_offsets) | set(group_offsets)):
        high = end_offsets.get(partition)
        current = current_offsets.get(partition)
        partitions.append({
            "partition": partition,
            "high_watermark": high,
            "current_offset": current,
            "lag": max(0.0, high - current) if high is not None and current is not None else pending_by_partition.get(partition),
            "pending_records": pending_by_partition.get(partition),
            "committed_offset": group_offsets.get(partition),
        })
    return {
        "available": True,
        "broker_ingress_bytes_per_second": ingress_rate,
        "records_produced_per_second": produced_rate,
        "records_produced_total": produced_total if produced_seen else None,
        "partitions": partitions,
    }


def dashboard_snapshot(name: str):
    """Collect only the selected dashboard's sources; no background polling."""
    if name == "application":
        return {
            "sampled_at": time.time(),
            "traffic": _traffic_history(),
            "fake_db": _fetch_fake_db(),
            "flink": _flink_snapshot(include_subtasks=True),
        }
    if name == "kafka":
        flink = _flink_snapshot(include_subtasks=True)
        return {
            "sampled_at": time.time(),
            "flink": flink,
            "broker": _redpanda_snapshot(flink),
        }
    if name == "flink":
        return {"sampled_at": time.time(), "flink": _flink_snapshot(include_subtasks=True)}
    if name == "windowing":
        return {
            "sampled_at": time.time(),
            "flink": _flink_snapshot(include_subtasks=True),
            "fake_db": _fetch_fake_db(),
        }
    if name == "fault-tolerance":
        return {
            "sampled_at": time.time(),
            "flink": _flink_snapshot(include_subtasks=False, include_checkpoints=True),
        }
    if name == "correctness":
        return {
            "sampled_at": time.time(),
            "traffic": _traffic_history(),
            "fake_db": _fetch_fake_db(),
        }
    raise KeyError(name)
