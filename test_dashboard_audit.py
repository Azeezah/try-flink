"""Exercise comparisons using the same batched journals and sink wire handler as a run."""
from io import BytesIO
import importlib.util
import json
import sqlite3
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import observability
from window_audit import WindowAudit, event_fingerprint, read_minute


spec = importlib.util.spec_from_file_location("fake_db", Path(__file__).parent / "fake-db/fake_db.py")
fake_db = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fake_db)


class DashboardTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.inputs = WindowAudit(self.root / ".click-audit.sqlite")
        self.outputs = WindowAudit(self.root / "outputs.sqlite")
        for audit in (self.inputs, self.outputs):
            audit.begin("123")
            self.addCleanup(audit.db.close)
        for target, changes in [(observability, {"ROOT": self.root, "_get_json": self.audit_request}),
                                (fake_db, {"audit": self.outputs, "sink_watermark": None,
                                           "late_dropped": 0, "discarded_writes": 0})]:
            override = patch.multiple(target, **changes)
            override.start()
            self.addCleanup(override.stop)

    def audit_request(self, url):
        self.outputs.flush()
        params = parse_qs(urlsplit(url).query)
        result = read_minute(self.root / "outputs.sqlite", int(params["minute"][0]) if "minute" in params else None)
        return {**result, "watermark_ms": fake_db.sink_watermark}, None

    def send(self, records):
        handler = object.__new__(fake_db.FakeDBRequestHandler)
        handler.rfile = BytesIO(b"".join(json.dumps(r).encode() + b"\n" for r in records))
        handler.wfile = BytesIO()
        handler.handle()
        self.assertEqual(handler.wfile.getvalue(), b"OK\n" * len(records))

    def test_window_lifecycle_and_discrepancies(self):
        def result(video, count=1, fingerprint=1):
            return dict(kind="window", run_id="123", videoid=video, window_ms=60000,
                        click_count=count, fired_ms=1000, fingerprint=fingerprint)
        for video in ("ok", "missing", "duplicate", "wrong count", "wrong ids", "late"):
            self.inputs.record("123", 60000, video, 1, 0, 0, 1000, fingerprint=1)
        self.inputs.plan([60000])
        self.inputs.finish_minute(60000)
        self.send([{"begin_run": "123"}, result("ok"), result("duplicate"), result("duplicate"),
                   result("wrong count", 2), result("wrong ids", fingerprint=2), result("unexpected"),
                   {**result("late"), "kind": "late"}, {"watermark": 119998}])
        self.assertTrue(all(r["status"] == "Open" for r in observability._comparison(60000)["rows"]))
        self.send([{"watermark": 119999}])
        sample = observability._comparison(None)
        self.assertEqual(sample["minute"], 60000)
        self.assertEqual({r["video"]: r["status"] for r in sample["rows"]}, {
            "ok": "Matched", "missing": "Missing output", "duplicate": "Duplicate output",
            "wrong count": "Count mismatch", "wrong ids": "Event IDs differ",
            "late": "Matched", "unexpected": "Unexpected output"})
        self.assertEqual(fake_db.discarded_writes, 6)
        self.assertEqual(fake_db.late_dropped, 1)
        self.inputs.begin("124")
        self.inputs.record("124", 60000, "ok", 1, 0, 0, 2000)
        self.inputs.flush()
        sample = observability._comparison(60000)
        self.assertFalse(sample["closed"])
        self.assertIsNone(sample["rows"][0]["actual"])

    def test_failed_endpoint_and_missing_group_commit_stay_unknown(self):
        self.inputs.record("123", 60000, "video", 1, 0, 0, 1000)
        self.inputs.flush()
        with patch.object(observability, "_get_json", return_value=(None, "offline")):
            sample = observability._comparison(None)
            self.assertFalse(sample["comparable"])
            self.assertIsNone(sample["rows"][0]["writes"])
        metrics = ('redpanda_kafka_max_offset{redpanda_topic="youtube-clicks",redpanda_partition="0"} 14595\n'
                   'redpanda_kafka_consumer_group_committed_offset{topic="youtube-clicks",partition="0",group="other"} 14000')
        with patch.object(observability, "_get_text", return_value=(metrics,None)), \
             patch.object(observability, "_committed_offsets", return_value={0:None}):
            self.assertIsNone(observability.dashboard_snapshot("kafka")["broker"]["partitions"][0]["lag"])

    def test_upgrade_preserves_legacy_counts_and_writes_new_checksums(self):
        path = self.root / "legacy.sqlite"
        db = sqlite3.connect(path)
        db.executescript("""
            CREATE TABLE run (id TEXT PRIMARY KEY);
            INSERT INTO run VALUES ('123');
            CREATE TABLE windows (
                minute INTEGER, video TEXT, clicks INTEGER, outputs INTEGER, late INTEGER,
                first_ms INTEGER, last_ms INTEGER, fired_ms INTEGER, PRIMARY KEY (minute, video)
            ) WITHOUT ROWID;
            INSERT INTO windows VALUES (60000, 'old', 3, 0, 0, 10, 15, 0);
        """)
        db.close()

        audit = WindowAudit(path)
        self.addCleanup(audit.db.close)
        audit.record("123", 60000, "old", 1, 0, 0, 20, fingerprint=1)
        audit.record("123", 60000, "new", 2, 0, 0, 20, fingerprint=42)
        audit.flush()
        rows = {row["video"]: row for row in read_minute(path, 60000)["rows"]}
        self.assertEqual(rows["old"]["clicks"], 4)
        self.assertIsNone(rows["old"]["fingerprint"])
        self.assertEqual(rows["new"]["fingerprint"], 42)

    def test_membership_hash(self):
        self.assertEqual(event_fingerprint(1), 1364076727)
        self.assertEqual(event_fingerprint(2), 821347078)
