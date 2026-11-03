from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys

from .bot import Deps, build_bot, build_dispatcher
from .config import load_config
from .logging import setup_logging
from .notifier import Notifier
from .registry import autodiscover, task_names
from .runner import Runner
from .scheduler import build_scheduler
from .store import Store

log = logging.getLogger("mybot")

CONFIG_PATH = "config.toml"


def _prepare(config_path: str):
    autodiscover()
    cfg = load_config(config_path)
    setup_logging(cfg.log_level)
    return cfg


async def _serve(config_path: str) -> None:
    cfg = _prepare(config_path)
    store = Store(cfg.db_path)
    bot = build_bot(cfg)
    notifier = Notifier(bot, cfg.telegram.default_chat_id)
    runner = Runner(cfg, store, notifier)
    scheduler = build_scheduler(cfg, runner)
    deps = Deps(cfg=cfg, runner=runner, store=store, scheduler=scheduler, config_path=config_path)
    dp = build_dispatcher(deps)

    scheduler.start()
    log.info(
        "启动完成：%d 个任务，时区 %s", len(scheduler.get_jobs()), cfg.timezone
    )

    stop = asyncio.Event()

    def _shutdown(*_args: object) -> None:
        log.info("收到退出信号，正在停止…")
        stop.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _shutdown)
        except NotImplementedError:  # Windows
            pass

    polling = asyncio.create_task(dp.start_polling(bot))
    stop_task = asyncio.create_task(stop.wait())
    try:
        await asyncio.wait({polling, stop_task}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        scheduler.shutdown(wait=False)
        polling.cancel()
        stop_task.cancel()
        await bot.session.close()
        store.close()
        log.info("已退出")


async def _run_once(config_path: str, name: str, dry_run: bool) -> int:
    autodiscover()
    cfg = load_config(config_path)
    setup_logging(cfg.log_level)
    store = Store(cfg.db_path)

    bot = None if dry_run else build_bot(cfg)
    notifier = None if bot is None else Notifier(bot, cfg.telegram.default_chat_id)
    runner = Runner(cfg, store, notifier)
    try:
        rec = await runner.run(name, trigger="manual", dry_run=dry_run)
    finally:
        if bot is not None:
            await bot.session.close()
        store.close()
    return 0 if rec.status == "ok" else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="mybot", description="定时任务 → Telegram")
    parser.add_argument("-c", "--config", default=CONFIG_PATH, help="配置文件路径")
    sub = parser.add_subparsers(dest="cmd")

    sub.add_parser("daemon", help="常驻运行：调度 + bot 交互（默认）")
    sub.add_parser("list", help="列出已注册任务")

    p_run = sub.add_parser("run", help="立即执行一个任务")
    p_run.add_argument("task")
    p_run.add_argument("--dry", action="store_true", help="只打印，不发送")

    args = parser.parse_args(argv)

    if args.cmd == "list":
        autodiscover()
        cfg = load_config(args.config)
        for name in task_names():
            tcfg = cfg.tasks.get(name)
            state = "已配置" if tcfg else "未配置（不会自动执行）"
            print(f"{name:20} {tcfg.cron if tcfg else '-':16} {state}")
        return 0

    if args.cmd == "run":
        return asyncio.run(_run_once(args.config, args.task, args.dry))

    try:
        asyncio.run(_serve(args.config))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
