from __future__ import annotations

import sqlite3
from pathlib import Path

from .models import RunRecord

_SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    task       TEXT    NOT NULL,
    trigger    TEXT    NOT NULL,
    status     TEXT    NOT NULL,
    started_at TEXT    NOT NULL,
    duration   REAL    NOT NULL,
    error      TEXT    NOT NULL DEFAULT '',
    message_id INTEGER
);
CREATE INDEX IF NOT EXISTS idx_runs_task ON runs(task, id DESC);
"""


class Store:
    """运行记录。写入量极小，直接同步 sqlite，不引异步驱动。"""

    def __init__(self, path: str) -> None:
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(p)
        self._conn.executescript(_SCHEMA)
        self._conn.commit()

    def save(self, rec: RunRecord) -> None:
        self._conn.execute(
            "INSERT INTO runs (task, trigger, status, started_at, duration, error, message_id)"
            " VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                rec.task,
                rec.trigger,
                rec.status,
                rec.started_at,
                round(rec.duration, 3),
                rec.error,
                rec.message_id,
            ),
        )
        self._conn.commit()

    def last(self, task: str | None = None, limit: int = 5) -> list[RunRecord]:
        sql = "SELECT task, trigger, status, started_at, duration, error, message_id FROM runs"
        args: list = []
        if task:
            sql += " WHERE task = ?"
            args.append(task)
        sql += " ORDER BY id DESC LIMIT ?"
        args.append(limit)
        rows = self._conn.execute(sql, args).fetchall()
        return [RunRecord(*row) for row in rows]

    def failures(self, limit: int = 5) -> list[RunRecord]:
        rows = self._conn.execute(
            "SELECT task, trigger, status, started_at, duration, error, message_id FROM runs"
            " WHERE status != 'ok' ORDER BY id DESC LIMIT ?",
            (limit,),
        ).fetchall()
        return [RunRecord(*row) for row in rows]

    def close(self) -> None:
        self._conn.close()
