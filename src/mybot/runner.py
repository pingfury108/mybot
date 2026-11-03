from __future__ import annotations

import asyncio
import inspect
import logging
import time
from datetime import datetime
from zoneinfo import ZoneInfo

from .config import AppConfig, TaskConfig
from .models import RunRecord, TaskResult
from .notifier import Notifier, esc
from .registry import get_task
from .store import Store

log = logging.getLogger(__name__)


def _render(res: TaskResult) -> str:
    if res.title:
        return f"<b>{esc(res.title)}</b>\n\n{res.body}".strip()
    return res.body.strip() or "(空结果)"


def _normalize(raw: object) -> TaskResult:
    if isinstance(raw, TaskResult):
        return raw
    if raw is None:
        return TaskResult(body="(空结果)")
    return TaskResult(body=str(raw))


class Runner:
    """执行任务并推送结果。同步/异步任务都支持，超时与并发在此统一收口。"""

    def __init__(self, cfg: AppConfig, store: Store, notifier: Notifier | None) -> None:
        self._cfg = cfg
        self._store = store
        self._notifier = notifier
        self._sem = asyncio.Semaphore(max(1, cfg.scheduler.max_concurrency))
        self._tz = ZoneInfo(cfg.timezone)

    def update_config(self, cfg: AppConfig) -> None:
        """热更新配置。并发上限改动需重启才生效。"""
        if cfg.scheduler.max_concurrency != self._cfg.scheduler.max_concurrency:
            log.warning("max_concurrency 变更需重启进程后生效")
        self._cfg = cfg
        self._tz = ZoneInfo(cfg.timezone)

    async def run(self, name: str, trigger: str = "manual", dry_run: bool = False) -> RunRecord:
        fn = get_task(name)
        started = datetime.now(self._tz).isoformat(timespec="seconds")
        t0 = time.monotonic()

        if fn is None:
            rec = RunRecord(name, trigger, "error", started, 0.0, "任务未注册")
            self._store.save(rec)
            log.error("任务未注册: %s", name)
            return rec

        tcfg = self._cfg.tasks.get(name) or TaskConfig(cron="")
        async with self._sem:
            log.info("任务开始 %s (trigger=%s)", name, trigger)
            try:
                res = await asyncio.wait_for(self._invoke(fn), timeout=tcfg.timeout)
                text = _render(_normalize(res))
                message_id = await self._emit(name, text, tcfg, dry_run)
                rec = RunRecord(name, trigger, "ok", started, time.monotonic() - t0, "", message_id)
            except TimeoutError:
                rec = RunRecord(
                    name, trigger, "timeout", started, time.monotonic() - t0, f"超时（>{tcfg.timeout}s）"
                )
            except Exception as e:  # noqa: BLE001 - 任务异常必须兜住，不能打死调度器
                log.exception("任务失败 %s", name)
                rec = RunRecord(
                    name, trigger, "error", started, time.monotonic() - t0, f"{type(e).__name__}: {e}"
                )

        self._store.save(rec)
        if rec.status != "ok" and tcfg.on_error == "notify" and not dry_run:
            await self._notify_failure(name, rec, tcfg)
        log.info("任务结束 %s status=%s 耗时=%.2fs", name, rec.status, rec.duration)
        return rec

    async def _invoke(self, fn) -> object:
        if inspect.iscoroutinefunction(fn):
            return await fn()
        result = await asyncio.to_thread(fn)
        if inspect.isawaitable(result):
            return await result
        return result

    async def _emit(self, name: str, text: str, tcfg: TaskConfig, dry_run: bool) -> int | None:
        if dry_run or self._notifier is None:
            print(f"\n===== [{name}] =====\n{text}\n")
            return None
        return await self._notifier.send(text, chat_id=tcfg.chat_id, thread_id=tcfg.thread_id)

    async def _notify_failure(self, name: str, rec: RunRecord, tcfg: TaskConfig) -> None:
        assert self._notifier is not None
        text = f"❌ <b>{esc(name)}</b> 执行失败\n<pre>{esc(rec.error[:500])}</pre>"
        try:
            await self._notifier.send(text, chat_id=tcfg.chat_id, thread_id=tcfg.thread_id)
        except Exception:  # noqa: BLE001
            log.exception("失败通知发送失败 %s", name)
