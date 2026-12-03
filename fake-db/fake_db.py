"""FakeDB: synchronously delay, count, acknowledge, and discard writes."""

from __future__ import annotations

import json
import math
import os
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from window_audit import WindowAudit, read_minute
from socketserver import StreamRequestHandler, ThreadingTCPServer


write_delay_ms = max(0.0, float(os.getenv("FAKE_DB_WRITE_DELAY_MS", "0")))
MAX_WRITE_DELAY_MS = max(1000, math.ceil(write_delay_ms))
lock = threading.RLock()
delay_changed = threading.Condition(lock)
AUDIT_PATH = os.getenv("OUTPUT_AUDIT_PATH", "/tmp/click-output.sqlite")
audit = None
sink_watermark = None
last_window = None
late_dropped = 0
started_at = time.time()
discarded_writes = 0
total_write_latency_seconds = 0.0
last_write_at: float | None = None
rate_bucket_epochs = [None] * 60
rate_buckets = [0] * 60
latency_samples_ms = deque(maxlen=512)


def percentile(sorted_values, percentile_rank):
    if not sorted_values:
        return None
    index = max(0, min(len(sorted_values) - 1, int((percentile_rank / 100) * len(sorted_values) + 0.999999) - 1))
    return sorted_values[index]


def metrics_snapshot():
    now = time.time()
    current_second = int(now)
    with lock:
        delay_ms = write_delay_ms
        window = last_window
        watermark = sink_watermark
        dropped = late_dropped
        recent_latencies = list(latency_samples_ms)
        writes = discarded_writes
        total_latency = total_write_latency_seconds
        latest_write_at = last_write_at
        recent_count = sum(
            rate_buckets[index]
            for index, epoch in enumerate(rate_bucket_epochs)
            if epoch is not None and current_second - 59 <= epoch <= current_second
        )
    ordered_latencies = sorted(recent_latencies)
    return {
        "window": window,
        "watermark_ms": watermark,
        "late_dropped": dropped,
        "service": "FakeDB",
        "write_delay_ms": delay_ms,
        "discarded_writes": writes,
        "writes_per_second_60s": recent_count / 60,
        "mean_write_latency_ms": (total_latency * 1000 / writes) if writes else 0,
        "write_latency_percentiles_ms": {
            "p50": percentile(ordered_latencies, 50),
            "p95": percentile(ordered_latencies, 95),
            "p99": percentile(ordered_latencies, 99),
            "sample_count": len(ordered_latencies),
            "window_size": latency_samples_ms.maxlen,
        },
        "last_write_at_unix": latest_write_at,
        "uptime_seconds": now - started_at,
    }


class FakeDBRequestHandler(StreamRequestHandler):
    def handle(self):
        global discarded_writes, total_write_latency_seconds, last_write_at
        global sink_watermark, last_window, late_dropped
        session_run = ""
        for line in self.rfile:
            value = json.loads(line)
            if "begin_run" in value:
                session_run = value["begin_run"]
                with lock:
                    if not session_run or audit.begin(session_run):
                        sink_watermark = None
                self.wfile.write(b"OK\n")
                continue
            if "watermark" in value:
                with lock:
                    if not session_run or session_run == audit.run:
                        sink_watermark = value["watermark"]
                self.wfile.write(b"OK\n")
                continue
            run = value.get("run_id")
            if value.get("kind") == "late":
                with lock:
                    late_dropped += 1
                    if run:
                        audit.record(run, value["window_ms"], value["videoid"], 0, 0, 1, time.time_ns() // 1_000_000,
                                     fingerprint=value["fingerprint"])
                self.wfile.write(b"OK\n")
                continue
            began = time.monotonic()
            with delay_changed:
                while True:
                    if write_delay_ms is None:
                        delay_changed.wait()
                        continue
                    # Time already spent waiting counts toward the new delay.
                    remaining = write_delay_ms / 1000 - (time.monotonic() - began)
                    if remaining <= 0:
                        break
                    delay_changed.wait(remaining)
                now = time.time()
                if value.get("kind") == "window":
                    received = int(now * 1000)
                    last_window = {**value, "received_ms": received}
                    if run:
                        audit.record(run, value["window_ms"], value["videoid"], value["click_count"],
                                     1, 0, received, value["fired_ms"], value["fingerprint"])
                discarded_writes += 1
                write_latency = time.monotonic() - began
                total_write_latency_seconds += write_latency
                latency_samples_ms.append(write_latency * 1000)
                last_write_at = now
                epoch_second = int(now)
                bucket = epoch_second % 60
                if rate_bucket_epochs[bucket] != epoch_second:
                    rate_bucket_epochs[bucket] = epoch_second
                    rate_buckets[bucket] = 0
                rate_buckets[bucket] += 1
            # The Flink task waits for this ACK, so delay directly slows the sink call.
            self.wfile.write(b"OK\n")
            self.wfile.flush()


class FakeDBTCPServer(ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


class MetricsHandler(BaseHTTPRequestHandler):
    def send_delay(self):
        with lock:
            body = json.dumps({"write_delay_ms": write_delay_ms, "max_delay_ms": MAX_WRITE_DELAY_MS}).encode()
        self.send_body(body, "application/json")

    def do_PUT(self):
        global write_delay_ms
        url = urlsplit(self.path)
        if url.path != "/write-delay":
            self.send_error(404)
            return
        try:
            value, = parse_qs(url.query, keep_blank_values=True).get("ms", [])
            delay_ms = None if value == "infinite" else int(value)
            if delay_ms is not None and not 0 <= delay_ms <= MAX_WRITE_DELAY_MS:
                raise ValueError
        except ValueError:
            self.send_error(400, f"Expected an integer from 0 to {MAX_WRITE_DELAY_MS} ms or 'infinite'")
            return
        with delay_changed:
            write_delay_ms = delay_ms
            delay_changed.notify_all()
        self.send_delay()

    def do_GET(self):
        if self.path == "/health":
            body = b"ok"
            content_type = "text/plain"
        elif self.path == "/metrics":
            body = json.dumps(metrics_snapshot()).encode("utf-8")
            content_type = "application/json"
        elif self.path == "/write-delay":
            self.send_delay()
            return
        elif urlsplit(self.path).path == "/audit":
            params = parse_qs(urlsplit(self.path).query)
            try:
                minute = int(params["minute"][0]) if "minute" in params else None
                before = int(params["before"][0]) if "before" in params else None
                with lock:
                    audit.flush()
                    run, watermark = audit.run, sink_watermark
                if "closed" in params and watermark is not None:
                    before = (watermark + 1) // 60000 * 60000 - 60000
                # The read-only SQLite snapshot can run concurrently with sink writes.
                result = read_minute(AUDIT_PATH, minute, before)
                result["watermark_ms"] = watermark if result.get("run") == run else None
            except (ValueError, OverflowError):
                self.send_error(400)
                return
            body = json.dumps(result).encode()
            content_type = "application/json"
        else:
            self.send_error(404)
            return

        self.send_body(body, content_type)

    def send_body(self, body, content_type):
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args):
        pass


if __name__ == "__main__":
    audit = WindowAudit(AUDIT_PATH)
    tcp_server = FakeDBTCPServer(("0.0.0.0", 9000), FakeDBRequestHandler)
    threading.Thread(target=tcp_server.serve_forever, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 8090), MetricsHandler).serve_forever()
