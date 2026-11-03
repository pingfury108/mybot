from __future__ import annotations

import json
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
    message_id INTEGER,
    notified   INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_runs_task ON runs(task, id DESC);
CREATE TABLE IF NOT EXISTS kv (
    key        TEXT PRIMARY KEY,
    value      TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""

_COLUMNS = ("task, trigger, status, started_at, duration, error, message_id, notified")


class Store:
    """运行记录 + 任务状态。写入量极小，直接同步 sqlite，不引异步驱动。"""

    def __init__(self, path: str) -> None:
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(p)
        self._conn.executescript(_SCHEMA)
        self._migrate()
        self._conn.commit()

    def _migrate(self) -> None:
        cols = {row[1] for row in self._conn.execute("PRAGMA table_info(runs)")}
        if "notified" not in cols:
            self._conn.execute("ALTER TABLE runs ADD COLUMN notified INTEGER NOT NULL DEFAULT 0")

    def save(self, rec: RunRecord) -> None:
        self._conn.execute(
            "INSERT INTO runs (task, trigger, status, started_at, duration, error, message_id, notified)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                rec.task,
                rec.trigger,
                rec.status,
                rec.started_at,
                round(rec.duration, 3),
                rec.error,
                rec.message_id,
                int(rec.notified),
            ),
        )
        self._conn.commit()

    def last(self, task: str | None = None, limit: int = 5) -> list[RunRecord]:
        sql = f"SELECT {_COLUMNS} FROM runs"
        args: list = []
        if task:
            sql += " WHERE task = ?"
            args.append(task)
        sql += " ORDER BY id DESC LIMIT ?"
        args.append(limit)
        return [self._row(r) for r in self._conn.execute(sql, args).fetchall()]

    def failures(self, limit: int = 5) -> list[RunRecord]:
        rows = self._conn.execute(
            f"SELECT {_COLUMNS} FROM runs WHERE status != 'ok' ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
        return [self._row(r) for r in rows]

    @staticmethod
    def _row(row: tuple) -> RunRecord:
        *head, notified = row
        return RunRecord(*head, notified=bool(notified))

    def get_state(self, key: str) -> dict:
        row = self._conn.execute("SELECT value FROM kv WHERE key = ?", (key,)).fetchone()
        return json.loads(row[0]) if row else {}

    def set_state(self, key: str, value: dict) -> None:
        self._conn.execute(
            "INSERT INTO kv (key, value, updated_at) VALUES (?, ?, datetime('now'))"
            " ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
            (key, json.dumps(value, ensure_ascii=False)),
        )
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()
