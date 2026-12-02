"""Local control panel for the Flink/Kafka click-stream playground."""

from __future__ import annotations

import json
import atexit
import math
import os
import subprocess
import threading
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from flask import Flask, Response, jsonify, request, send_file

from observability import FAKEDB_URL, dashboard_snapshot
from traffic_metrics import read_range, read_recent


ROOT = Path(__file__).resolve().parent
CONTROL_FILE = ROOT / ".simulation-control.json"
METRICS_FILE = ROOT / ".traffic-metrics.bin"
app = Flask(__name__)

lock = threading.RLock()
simulator: subprocess.Popen | None = None
last_db_blocked_ms: int | None = None
state = {"running": False, "paused": False, "speed": 120, "message": "Ready"}


def save_control():
    CONTROL_FILE.write_text(json.dumps({"paused": state["paused"], "speed": state["speed"]}))


def alive(process):
    return process is not None and process.poll() is None


def run_command(args, **kwargs):
    return subprocess.Popen(args, cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT, **kwargs)


def wait_for_flink(timeout=45):
    import urllib.request

    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen("http://127.0.0.1:8081/overview", timeout=1):
                return True
        except Exception:
            time.sleep(1)
    return False


def stop_process(process):
    if alive(process):
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def start_stack():
    global simulator
    with lock:
        if state["running"]:
            return
        state.update(running=True, paused=False, message="Building Flink job…")
        save_control()
        print("Building Flink job…", flush=True)
        subprocess.run(
            ["docker", "compose", "--profile", "build", "run", "--rm", "job-builder"],
            cwd=ROOT,
            check=True,
        )
        print("Flink job built.", flush=True)
        state["message"] = "Starting Docker services…"
        subprocess.run(["docker", "compose", "up", "-d"], cwd=ROOT, check=True)
        if not wait_for_flink():
            state.update(running=False, message="Flink did not become ready")
            return
        state["message"] = "Submitting Flink job…"
        run_id = str(time.time_ns())
        subprocess.run(
            [
                "docker", "compose", "exec", "-T", "jobmanager", "./bin/flink", "run", "-d",
                "-c", "com.tryflink.ClicksPerMinuteJob", "/opt/flink/jobs/clicks-per-minute-job.jar", run_id,
            ],
            cwd=ROOT,
            check=True,
            timeout=90,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.STDOUT,
        )
        simulator = run_command(
            ["python3", "run-sim.py"],
            env={**os.environ, "SIM_RUN_ID": run_id, "SIM_CONTROL_FILE": str(CONTROL_FILE), "SIM_METRICS_FILE": str(METRICS_FILE)},
        )
        state["message"] = "Traffic is running"


def stop_stack():
    global simulator
    with lock:
        stop_process(simulator)
        simulator = None
        subprocess.run(["docker", "compose", "down", "--remove-orphans"], cwd=ROOT, check=False)
        state.update(running=False, paused=False, message="Stopped")
        save_control()


@atexit.register
def stop_simulator_on_exit():
    stop_stack()


@app.get("/")
def index():
    return send_file(ROOT / "static" / "app" / "index.html")


@app.get("/dashboards")
def dashboards():
    return send_file(ROOT / "static" / "app" / "index.html")


@app.get("/fault-injection")
def fault_injection():
    return send_file(ROOT / "static" / "app" / "index.html")


@app.route("/api/faults/db-delay", methods=["GET", "PUT"])
def db_delay():
    global last_db_blocked_ms
    url = FAKEDB_URL + "/write-delay"
    updating = request.method == "PUT"
    if updating:
        url += "?" + urlencode({"ms": request.args.getlist("ms")}, doseq=True)
    try:
        with urlopen(Request(url, method="PUT" if updating else "GET"), timeout=2) as response:
            delay = json.load(response)
            if updating and delay["write_delay_ms"] is None:
                last_db_blocked_ms = time.time_ns() // 1_000_000
            return jsonify(delay)
    except HTTPError as error:
        if error.code == 400:
            return jsonify(error=error.reason), 400
        return jsonify(error=f"FakeDB returned HTTP {error.code}. Restart FakeDB to load the fault controls."), 502
    except (OSError, ValueError):
        return jsonify(error="FakeDB is unavailable. Start the stack from Traffic controls."), 503


@app.route("/api/faults/taskmanager", methods=["GET", "POST"])
def kill_taskmanager():
    if request.method == "POST" and not request.is_json:
        return jsonify(error="Expected a JSON request"), 415
    try:
        with lock:
            containers = subprocess.run(
                ["docker", "compose", "ps", "--all", "-q", "taskmanager"],
                cwd=ROOT, check=True, capture_output=True, text=True, timeout=10,
            ).stdout.splitlines()
            if not containers:
                return jsonify(error="No TaskManager container exists. Start the stack from Traffic controls."), 409
            worker = containers[0]
            state_result = subprocess.run(
                ["docker", "inspect", "--format", "{{.State.Status}}", worker],
                cwd=ROOT, check=True, capture_output=True, text=True, timeout=10,
            )
            running = state_result.stdout.strip() == "running"
            if request.method == "GET":
                return jsonify(running=running, container_id=worker)
            if running:
                subprocess.run(["docker", "kill", worker], cwd=ROOT, check=True, capture_output=True, text=True, timeout=10)
            else:
                subprocess.run(["docker", "start", worker], cwd=ROOT, check=True, capture_output=True, text=True, timeout=10)
        return jsonify(running=not running, container_id=worker)
    except subprocess.TimeoutExpired:
        return jsonify(error="Docker timed out. Check the worker in the Flink UI."), 504
    except subprocess.CalledProcessError as error:
        return jsonify(error=(error.stderr or "").strip() or "Docker could not kill the TaskManager."), 503
    except OSError:
        return jsonify(error="Docker is unavailable. Check that Docker is running."), 503


@app.get("/api/dashboards/<name>")
def dashboard_data(name):
    if name not in {"application", "kafka", "flink", "windowing", "fault-tolerance", "correctness"}:
        return jsonify({"error": "Unknown dashboard"}), 404
    minute = request.args.get("minute", type=int)
    if "minute" in request.args and (minute is None or not 0 <= minute <= 253402300740000 or minute % 60000):
        return jsonify({"error": "Expected an event-time minute in epoch milliseconds"}), 400
    data = dashboard_snapshot(name, minute)
    if name == "flink":
        data["last_db_blocked_ms"] = last_db_blocked_ms
    return jsonify(data)


@app.get("/api/status")
def status():
    with lock:
        if state["running"] and not alive(simulator):
            state["running"] = False
            state["message"] = "Simulation finished"
        return jsonify(state)


@app.get("/api/traffic")
def traffic_metrics():
    return Response(
        read_recent(METRICS_FILE),
        mimetype="application/octet-stream",
        headers={"Cache-Control": "no-store"},
    )


@app.get("/api/traffic/history")
def traffic_history():
    try:
        start = float(request.args["start"]) if "start" in request.args else None
        end = float(request.args["end"]) if "end" in request.args else None
        window = float(request.args.get("window", "900"))
        points = int(request.args.get("points", "600"))
        if (start is not None and not math.isfinite(start)) or (end is not None and not math.isfinite(end)):
            raise ValueError
        if not math.isfinite(window) or window <= 0 or start is not None and end is not None and start > end:
            raise ValueError
        if points < 1 or points > 2000:
            raise ValueError
        return jsonify(read_range(METRICS_FILE, start, end, window, points))
    except (TypeError, ValueError):
        return jsonify(error="Expected an ordered time range, a positive window, and 1–2000 points."), 400


@app.post("/api/start")
def start():
    try:
        start_stack()
        return status()
    except (OSError, subprocess.CalledProcessError) as error:
        state.update(running=False, message=f"Could not start: {error}")
        return jsonify(state), 500


@app.post("/api/stop")
def stop():
    stop_stack()
    return status()


@app.post("/api/restart")
def restart():
    stop_stack()
    return start()


@app.post("/api/traffic")
def traffic():
    with lock:
        state["paused"] = bool(request.json.get("paused", False))
        state["message"] = "Traffic is paused" if state["paused"] else "Traffic is running"
        save_control()
    return status()


@app.post("/api/speed")
def speed():
    value = float(request.json.get("speed", 120))
    if value not in (1, 60, 120, 1000, 5000, 10000):
        return jsonify({"error": "Speed must be 1, 60, 120, 1000, 5000, or 10000"}), 400
    with lock:
        state["speed"] = int(value)
        save_control()
    return status()


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5000, debug=False)
