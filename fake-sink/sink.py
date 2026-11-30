"""A synchronous TCP sink that delays, counts, acknowledges, and discards records."""

from __future__ import annotations

import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from socketserver import StreamRequestHandler, ThreadingTCPServer


DELAY_SECONDS = max(0.0, float(os.getenv("SINK_DELAY_MS", "0")) / 1000)
lock = threading.Lock()
started_at = time.time()
processed_records = 0
total_processing_seconds = 0.0
last_processed_at: float | None = None
rate_bucket_epochs = [None] * 60
rate_buckets = [0] * 60


def metrics_snapshot():
    now = time.time()
    current_second = int(now)
    with lock:
        recent_count = sum(
            rate_buckets[index]
            for index, epoch in enumerate(rate_bucket_epochs)
            if epoch is not None and current_second - 59 <= epoch <= current_second
        )
        return {
            "sink": "fake-discard",
            "delay_ms": DELAY_SECONDS * 1000,
            "processed_records": processed_records,
            "records_per_second_60s": recent_count / 60,
            "mean_processing_ms": (total_processing_seconds * 1000 / processed_records) if processed_records else 0,
            "last_processed_at_unix": last_processed_at,
            "uptime_seconds": now - started_at,
        }


class SinkRequestHandler(StreamRequestHandler):
    def handle(self):
        global processed_records, total_processing_seconds, last_processed_at
        for line in self.rfile:
            began = time.monotonic()
            if DELAY_SECONDS:
                time.sleep(DELAY_SECONDS)
            now = time.time()
            with lock:
                processed_records += 1
                total_processing_seconds += time.monotonic() - began
                last_processed_at = now
                epoch_second = int(now)
                bucket = epoch_second % 60
                if rate_bucket_epochs[bucket] != epoch_second:
                    rate_bucket_epochs[bucket] = epoch_second
                    rate_buckets[bucket] = 0
                rate_buckets[bucket] += 1
            # The Flink task waits for this ACK, so delay directly slows the sink call.
            self.wfile.write(b"OK\n")
            self.wfile.flush()


class SinkTCPServer(ThreadingTCPServer):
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
    tcp_server = SinkTCPServer(("0.0.0.0", 9000), SinkRequestHandler)
    threading.Thread(target=tcp_server.serve_forever, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 8090), MetricsHandler).serve_forever()
