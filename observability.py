"""Monitoramento persistente de execuções, com estados terminais imutáveis."""
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
import json
import logging
import math
import sqlite3
from time import perf_counter
from typing import Iterator
from uuid import uuid4


class Failure(str, Enum):
    QUALITY = "quality"
    TRANSIENT = "transient"
    UNEXPECTED = "unexpected"


class QualityError(ValueError):
    pass


def classify(error: BaseException) -> Failure:
    if isinstance(error, QualityError):
        return Failure.QUALITY
    if isinstance(error, (TimeoutError, ConnectionError)):
        return Failure.TRANSIENT
    return Failure.UNEXPECTED


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass
class Metrics:
    received: int = 0
    accepted: int = 0
    rejected: int = 0

    def add(self, received: int, accepted: int, rejected: int) -> None:
        values = (received, accepted, rejected)
        if any(type(v) is not int or v < 0 for v in values) or received != accepted + rejected:
            raise ValueError("Métricas inválidas: recebido deve ser igual a aceito + rejeitado.")
        self.received += received
        self.accepted += accepted
        self.rejected += rejected


SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    pipeline TEXT NOT NULL,
    stage TEXT NOT NULL,
    parent_id TEXT REFERENCES runs(run_id),
    started_at TEXT NOT NULL,
    finished_at TEXT,
    status TEXT NOT NULL CHECK(status IN ('running','success','failure')),
    sla_seconds REAL NOT NULL CHECK(sla_seconds > 0),
    duration_seconds REAL CHECK(duration_seconds >= 0),
    received INTEGER NOT NULL DEFAULT 0 CHECK(received >= 0),
    accepted INTEGER NOT NULL DEFAULT 0 CHECK(accepted >= 0),
    rejected INTEGER NOT NULL DEFAULT 0 CHECK(rejected >= 0),
    sla_breach INTEGER CHECK(sla_breach IN (0,1)),
    error_category TEXT,
    CHECK(received = accepted + rejected)
);
CREATE INDEX IF NOT EXISTS idx_runs_pipeline_started ON runs(pipeline, started_at);
CREATE INDEX IF NOT EXISTS idx_runs_parent ON runs(parent_id);
"""


class Monitor:
    def __init__(self, path: str, logger: logging.Logger | None = None):
        self.path = path
        self.logger = logger if logger is not None else logging.getLogger(__name__)
        with closing(self._connect()) as db:
            db.executescript(SCHEMA)

    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.path, timeout=30)
        db.execute("PRAGMA foreign_keys=ON")
        return db

    def _log(self, event: str, run_id: str, **fields) -> None:
        # Não registra payloads nem mensagens de exceção potencialmente sensíveis.
        self.logger.info(json.dumps({"event": event, "run_id": run_id, **fields},
                                    ensure_ascii=False, separators=(",", ":")))

    def start(self, pipeline: str, stage: str, sla_seconds: float, parent_id: str | None = None) -> str:
        if not pipeline.strip() or not stage.strip() or not math.isfinite(sla_seconds) or sla_seconds <= 0:
            raise ValueError("Pipeline, etapa e SLA válidos são obrigatórios.")
        run_id = uuid4().hex
        with closing(self._connect()) as db, db:
            db.execute("INSERT INTO runs(run_id,pipeline,stage,parent_id,started_at,status,sla_seconds) VALUES (?,?,?,?,?,'running',?)",
                       (run_id,pipeline,stage,parent_id,utc_now(),sla_seconds))
        self._log("run_started",run_id,pipeline=pipeline,stage=stage,parent_id=parent_id)
        return run_id

    def finish(self, run_id: str, metrics: Metrics, duration: float, error: Failure | None = None) -> None:
        if not math.isfinite(duration) or duration < 0:
            raise ValueError("Duração inválida.")
        status = "failure" if error is not None else "success"
        category = error.value if error is not None else None
        with closing(self._connect()) as db, db:
            cursor = db.execute("""
                UPDATE runs SET finished_at=?,status=?,duration_seconds=?,received=?,accepted=?,rejected=?,
                    sla_breach=CASE WHEN ? > sla_seconds THEN 1 ELSE 0 END,error_category=?
                WHERE run_id=? AND status='running'
                """,(utc_now(),status,duration,metrics.received,metrics.accepted,metrics.rejected,duration,category,run_id))
            if cursor.rowcount != 1:
                raise ValueError("Execução inexistente ou já finalizada.")
        self._log("run_finished",run_id,status=status,duration_seconds=duration,
                  received=metrics.received,accepted=metrics.accepted,rejected=metrics.rejected,error_category=category)

    @contextmanager
    def track(self, pipeline: str, stage: str, sla_seconds: float, parent_id: str | None = None) -> Iterator[tuple[str, Metrics]]:
        run_id = self.start(pipeline,stage,sla_seconds,parent_id)
        metrics = Metrics()
        started = perf_counter()
        try:
            yield run_id, metrics
        except BaseException as error:
            self.finish(run_id,metrics,perf_counter()-started,classify(error))
            raise
        else:
            self.finish(run_id,metrics,perf_counter()-started)

    def summary(self, pipeline: str, *, since: str = "") -> dict:
        with closing(self._connect()) as db:
            db.row_factory = sqlite3.Row
            row = db.execute("""
                SELECT COUNT(*) AS runs,
                    COUNT(CASE WHEN status='running' THEN 1 END) AS running,
                    COUNT(CASE WHEN status='success' THEN 1 END) AS succeeded,
                    COUNT(CASE WHEN status='failure' THEN 1 END) AS failed,
                    COALESCE(SUM(sla_breach),0) AS sla_breaches,
                    COALESCE(SUM(received),0) AS received,
                    COALESCE(SUM(accepted),0) AS accepted,
                    COALESCE(SUM(rejected),0) AS rejected,
                    AVG(duration_seconds) AS mean_duration_seconds
                FROM runs WHERE pipeline=? AND started_at>=?
                """,(pipeline,since)).fetchone()
        result = dict(row)
        terminal = result["succeeded"] + result["failed"]
        result["success_rate"] = result["succeeded"]/terminal if terminal else None
        result["rejection_rate"] = result["rejected"]/result["received"] if result["received"] else None
        return result
