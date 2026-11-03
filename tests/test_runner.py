from __future__ import annotations

import logging

import pytest

from mybot.config import AppConfig
from mybot.models import TaskContext, TaskResult
from mybot.registry import task
from mybot.runner import Runner
from mybot.store import Store


class OkNotifier:
    def __init__(self) -> None:
        self.sent: list[str] = []

    async def send(self, text: str, chat_id=None, thread_id=None, **kw):  # noqa: ANN001
        self.sent.append(text)
        return 42


class DeadNotifier:
    async def send(self, *a, **kw):  # noqa: ANN001
        raise TimeoutError()


def _cfg() -> AppConfig:
    return AppConfig.model_validate(
        {
            "telegram": {"bot_token": "x", "default_chat_id": 1},
            "tasks": {"_t_ok": {"cron": "* * * * *", "timeout": 5}},
        }
    )


@task("_t_ok")
def _t_ok() -> TaskResult:
    res = TaskResult(body="hello")
    res.on_delivered = lambda _mid: delivered.append(True)  # noqa: B023
    return res


delivered: list[bool] = []


@pytest.mark.asyncio
async def test_delivered_marks_notified_and_fires_callback(tmp_path) -> None:
    delivered.clear()
    store = Store(str(tmp_path / "a.db"))
    runner = Runner(_cfg(), store, OkNotifier())
    rec = await runner.run("_t_ok")
    assert (rec.status, rec.notified, rec.message_id) == ("ok", True, 42)
    assert delivered == [True]
    store.close()


@pytest.mark.asyncio
async def test_send_failure_keeps_status_ok(tmp_path) -> None:
    delivered.clear()
    store = Store(str(tmp_path / "b.db"))
    runner = Runner(_cfg(), store, DeadNotifier())
    rec = await runner.run("_t_ok")
    assert (rec.status, rec.notified, rec.message_id) == ("ok", False, None)
    assert delivered == []  # 未送达不触发回调
    store.close()


def test_mark_delivered_updates_state(tmp_path) -> None:
    from mybot.tasks.souti_watch import STATE_KEY, _mark_delivered

    store = Store(str(tmp_path / "c.db"))
    store.set_state(STATE_KEY, {"level": "unknown", "notified_level": "", "notified_at": 0})
    ctx = TaskContext("souti_watch", {}, "Asia/Shanghai", logging.getLogger("t"), store)
    _mark_delivered(ctx, "unknown", 1234)
    got = store.get_state(STATE_KEY)
    assert (got["notified_level"], got["notified_at"]) == ("unknown", 1234)
    store.close()
