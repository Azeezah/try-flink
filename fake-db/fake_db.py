"""FakeDB: synchronously delay, count, acknowledge, and discard writes."""

from __future__ import annotations

import json
import os
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from socketserver import StreamRequestHandler, ThreadingTCPServer


WRITE_DELAY_SECONDS = max(0.0, float(os.getenv("FAKE_DB_WRITE_DELAY_MS", "0")) / 1000)
lock = threading.Lock()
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
        "service": "FakeDB",
        "write_delay_ms": WRITE_DELAY_SECONDS * 1000,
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
        for line in self.rfile:
            began = time.monotonic()
            if WRITE_DELAY_SECONDS:
                time.sleep(WRITE_DELAY_SECONDS)
            now = time.time()
            with lock:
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
    def do_GET(self):
        if self.path == "/health":
            body = b"ok"
            content_type = "text/plain"
        elif self.path == "/metrics":
            body = json.dumps(metrics_snapshot()).encode("utf-8")
            content_type = "application/json"
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args):
        pass


if __name__ == "__main__":
    tcp_server = FakeDBTCPServer(("0.0.0.0", 9000), FakeDBRequestHandler)
    threading.Thread(target=tcp_server.serve_forever, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 8090), MetricsHandler).serve_forever()
