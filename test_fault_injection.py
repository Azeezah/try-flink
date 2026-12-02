import atexit
import http.client
import importlib
import socket
import subprocess
import threading
import unittest
from unittest.mock import patch

import app


fake_db = importlib.import_module("fake-db.fake_db")


def setUpModule():
    # The Flask test client does not own the user's Compose stack.
    atexit.unregister(app.stop_simulator_on_exit)


class FaultInjectionTests(unittest.TestCase):
    def setUp(self):
        self.client = app.app.test_client()

    def connect_handler(self, handler):
        client, peer = socket.socketpair()
        client.settimeout(2)

        def serve():
            with peer:
                handler(peer, ("127.0.0.1", 0), None)

        worker = threading.Thread(target=serve)
        worker.start()
        self.addCleanup(worker.join, 2)
        self.addCleanup(client.close)
        return client

    def test_delay_changes_on_an_open_sink_connection(self):
        def connect(http_connection):
            http_connection.sock = self.connect_handler(fake_db.MetricsHandler)

        sink = self.connect_handler(fake_db.FakeDBRequestHandler)
        with sink.makefile("rb") as acknowledgements, patch.object(http.client.HTTPConnection, "connect", connect), \
             patch.object(fake_db, "write_delay_ms", 10), patch.object(fake_db.time, "sleep") as sleep:
            path = "/api/faults/db-delay"
            self.assertEqual(self.client.get(path).json["write_delay_ms"], 10)
            for delay in (150, 0):
                self.assertEqual(self.client.put(f"{path}?ms={delay}").json["write_delay_ms"], delay)
                self.assertEqual(fake_db.metrics_snapshot()["write_delay_ms"], delay)
                sink.sendall(b'{}\n')
                self.assertEqual(acknowledgements.readline(), b'OK\n')
            sleep.assert_called_once_with(0.15)
            for invalid in ("", "?ms=-1", "?ms=bad", f"?ms={fake_db.MAX_WRITE_DELAY_MS + 1}", "?ms=0&ms=1"):
                self.assertEqual(self.client.put(path + invalid).status_code, 400)
            self.assertEqual(self.client.get(path).json["write_delay_ms"], 0)

    @patch("app.subprocess.run")
    def test_kill_selects_one_running_worker_in_this_project(self, run):
        run.return_value.stdout = "worker-one\nworker-two\n"
        response = self.client.post("/api/faults/kill-taskmanager", json={})
        self.assertEqual(response.json, {"container_id": "worker-one"})
        self.assertEqual([call.args[0] for call in run.call_args_list], [
            ["docker", "compose", "ps", "--status", "running", "-q", "taskmanager"],
            ["docker", "kill", "worker-one"],
        ])
        self.assertEqual(run.call_args_list[0].kwargs["cwd"], app.ROOT)

    @patch("app.subprocess.run")
    def test_kill_reports_no_worker_and_docker_failure(self, run):
        run.return_value.stdout = ""
        path = "/api/faults/kill-taskmanager"
        self.assertEqual(self.client.post(path, json={}).status_code, 409)
        run.assert_called_once()
        run.side_effect = subprocess.CalledProcessError(1, "docker", stderr="Docker daemon unavailable")
        response = self.client.post(path, json={})
        self.assertEqual(response.status_code, 503)
        self.assertIn("Docker daemon unavailable", response.json["error"])
