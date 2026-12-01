import io
import json
import logging
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from observability import Monitor, Metrics, Failure, QualityError
from scenarios import process, expected_rejections


class MonitorTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = str(Path(directory.name)/"monitor.sqlite3")
        self.stream = io.StringIO()
        self.logger = logging.Logger("test",level=logging.INFO)
        self.logger.addHandler(logging.StreamHandler(self.stream))
        self.monitor = Monitor(self.path,self.logger)

    def test_realistic_metrics_and_lineage(self):
        with self.monitor.track("pedidos","quality",30) as (root,metrics):
            self.assertEqual(process(1000,127,metrics.add),(980,20))
            with self.monitor.track("pedidos","publish",30,parent_id=root) as (child,_):
                pass
        result = self.monitor.summary("pedidos")
        self.assertEqual((result["runs"],result["succeeded"],result["received"],result["rejected"]),(2,2,1000,20))
        self.assertEqual(result["success_rate"],1)
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute("SELECT parent_id FROM runs WHERE run_id=?",(child,)).fetchone()[0],root)

    def test_failures_and_safe_logs(self):
        for error,category in [(QualityError("segredo-ficticio"),Failure.QUALITY),(TimeoutError("segredo-ficticio"),Failure.TRANSIENT),(RuntimeError("segredo-ficticio"),Failure.UNEXPECTED)]:
            with self.assertRaises(type(error)):
                with self.monitor.track("pedidos","quality",30) as (_,metrics):
                    metrics.add(100,98,2)
                    raise error
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(set(db.execute("SELECT error_category FROM runs").fetchall()),{(e.value,) for e in Failure})
        logs = self.stream.getvalue()
        self.assertNotIn("segredo-ficticio",logs)
        self.assertEqual(len([json.loads(line) for line in logs.splitlines()]),6)
        self.assertEqual(self.monitor.summary("pedidos")["failed"],3)

    def test_sla_and_terminal_state(self):
        run = self.monitor.start("pedidos","ingestion",1)
        self.assertEqual(self.monitor.summary("pedidos")["running"],1)
        self.monitor.finish(run,Metrics(),1.1)
        self.assertEqual(self.monitor.summary("pedidos")["sla_breaches"],1)
        with self.assertRaises(ValueError):
            self.monitor.finish(run,Metrics(),0)

    def test_metrics_and_configuration(self):
        with self.assertRaises(ValueError):
            Metrics().add(10,9,2)
        with self.assertRaises(ValueError):
            self.monitor.start("pedidos","quality",float("nan"))
        self.assertIsNone(self.monitor.summary("unknown")["success_rate"])
        for n in (0,1,2,99,100,101,102,999):
            accepted,rejected = process(n,17,lambda *args: None)
            self.assertEqual(rejected,expected_rejections(n))
            self.assertEqual(accepted+rejected,n)

    def test_persistence_and_scope(self):
        run = self.monitor.start("pedidos","quality",1)
        self.monitor.finish(run,Metrics(10,9,1),0.5)
        second = Monitor(self.path,self.logger)
        self.assertEqual(second.summary("pedidos")["received"],10)
        self.assertEqual(second.summary("other")["runs"],0)
        self.assertEqual(second.summary("pedidos",since="2099-01-01")["runs"],0)
        with self.assertRaises(sqlite3.IntegrityError):
            second.start("pedidos","quality",1,parent_id="missing")
