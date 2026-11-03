from __future__ import annotations

import asyncio
import inspect
import logging
import time
from datetime import datetime
from zoneinfo import ZoneInfo

from .config import AppConfig, TaskConfig
from .models import RunRecord, TaskContext, TaskResult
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


def _wants_ctx(fn) -> bool:
    try:
        return "ctx" in inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return False


class Runner:
    """执行任务并推送结果。同步/异步任务都支持。

    边界：任务执行受 timeout 约束；推送在超时之外单独计时，
    推送失败只标记 notified=False，不会把任务状态改写成 timeout。
    """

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
        ctx = TaskContext(
            name=name,
            options=dict(tcfg.options),
            timezone=self._cfg.timezone,
            logger=log,
            store=self._store,
            dry_run=dry_run,
        )

        log.info("任务开始 %s (trigger=%s)", name, trigger)
        raw: object = None
        status, error = "ok", ""
        async with self._sem:
            try:
                raw = await asyncio.wait_for(self._invoke(fn, ctx), timeout=tcfg.timeout)
            except TimeoutError:
                status, error = "timeout", f"超时（>{tcfg.timeout}s）"
            except Exception as e:  # noqa: BLE001 - 任务异常必须兜住，不能打死调度器
                log.exception("任务失败 %s", name)
                status, error = "error", f"{type(e).__name__}: {e}"
        duration = time.monotonic() - t0  # 只算执行，不含推送

        message_id: int | None = None
        notified = False
        if status == "ok":
            if raw is None:  # 任务主动静默（如监控类任务无变化）
                log.info("任务静默 %s（无变化）", name)
            else:
                res = _normalize(raw)
                text = _render(res)
                message_id, notified = await self._deliver(name, text, tcfg, dry_run, res)
        elif tcfg.on_error == "notify" and not dry_run:
            notified = await self._notify_failure(name, error, tcfg)

        rec = RunRecord(name, trigger, status, started, duration, error, message_id, notified)
        self._store.save(rec)
        log.info(
            "任务结束 %s status=%s 耗时=%.2fs notified=%s", name, status, duration, notified
        )
        return rec

    async def _invoke(self, fn, ctx: TaskContext) -> object:
        wants_ctx = _wants_ctx(fn)
        if inspect.iscoroutinefunction(fn):
            return await (fn(ctx) if wants_ctx else fn())
        result = await asyncio.to_thread(fn, ctx) if wants_ctx else await asyncio.to_thread(fn)
        if inspect.isawaitable(result):
            return await result
        return result

    async def _deliver(
        self, name: str, text: str, tcfg: TaskConfig, dry_run: bool, res: TaskResult | None = None
    ) -> tuple[int | None, bool]:
        if dry_run or self._notifier is None:
            print(f"\n===== [{name}] =====\n{text}\n")
            return None, False
        try:
            message_id = await self._notifier.send(
                text, chat_id=tcfg.chat_id, thread_id=tcfg.thread_id
            )
            if message_id is not None and res is not None and res.on_delivered:
                try:
                    res.on_delivered(message_id)
                except Exception:  # noqa: BLE001 - 回调失败不影响推送结论
                    log.warning("on_delivered 回调失败 %s", name, exc_info=True)
            return message_id, message_id is not None
        except TimeoutError:
            log.warning("推送超时 %s（网络不通？消息未送达）", name)
        except Exception as e:  # noqa: BLE001 - 推送失败不影响任务结论
            log.warning("推送失败 %s: %s: %s", name, type(e).__name__, e)
        return None, False

    async def _notify_failure(self, name: str, error: str, tcfg: TaskConfig) -> bool:
        assert self._notifier is not None
        text = f"❌ <b>{esc(name)}</b> 执行失败\n<pre>{esc(error[:500])}</pre>"
        try:
            message_id = await self._notifier.send(
                text, chat_id=tcfg.chat_id, thread_id=tcfg.thread_id
            )
            return message_id is not None
        except TimeoutError:
            log.warning("失败通知发送超时（网络不通？）%s", name)
        except Exception as e:  # noqa: BLE001
            log.warning("失败通知发送失败 %s: %s: %s", name, type(e).__name__, e)
        return False
