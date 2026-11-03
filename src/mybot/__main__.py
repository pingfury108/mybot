from __future__ import annotations

import asyncio
import logging
import signal

import click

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


async def _serve(config_path: str) -> None:
    autodiscover()
    cfg = load_config(config_path)
    setup_logging(cfg.log_level)

    store = Store(cfg.db_path)
    bot = build_bot(cfg)
    notifier = Notifier(bot, cfg.telegram.default_chat_id)
    runner = Runner(cfg, store, notifier)
    scheduler = build_scheduler(cfg, runner)
    deps = Deps(cfg=cfg, runner=runner, store=store, scheduler=scheduler, config_path=config_path)
    dp = build_dispatcher(deps)

    scheduler.start()
    log.info("启动完成：%d 个任务，时区 %s", len(scheduler.get_jobs()), cfg.timezone)

    stop = asyncio.Event()

    loop = asyncio.get_running_loop()

    def _shutdown(signum: int) -> None:
        log.info("收到信号 %s，正在停止…", signal.Signals(signum).name)
        stop.set()

    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        try:
            loop.add_signal_handler(sig, _shutdown, sig)
        except (NotImplementedError, AttributeError):  # Windows / 无 SIGHUP
            pass

    # handle_signals=False：否则 aiogram 会覆盖上面的信号处理器
    polling = asyncio.create_task(_polling_supervisor(dp, bot, stop))
    stop_task = asyncio.create_task(stop.wait())
    try:
        await asyncio.wait({polling, stop_task}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        log.info("开始停止：polling_done=%s", polling.done())
        scheduler.shutdown(wait=False)
        polling.cancel()
        stop_task.cancel()
        await bot.session.close()
        store.close()
        log.info("已退出")


async def _polling_supervisor(dp, bot, stop: asyncio.Event) -> None:
    """polling 因网络故障退出时不拖死进程，退避重连（调度照常跑）。"""
    while not stop.is_set():
        try:
            await dp.start_polling(bot, handle_signals=False)
            return  # 正常返回 = 已收到停止信号
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 - 网络/上游异常都不该终止进程
            log.exception("polling 异常退出，5s 后重连")
            try:
                await asyncio.wait_for(stop.wait(), timeout=5)
            except TimeoutError:
                continue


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


@click.group(invoke_without_command=True, help="定时任务 → Telegram。不带子命令即常驻运行。")
@click.option("-c", "--config", "config_path", default=CONFIG_PATH, show_default=True, help="配置文件路径")
@click.pass_context
def cli(ctx: click.Context, config_path: str) -> None:
    ctx.ensure_object(dict)
    ctx.obj["config"] = config_path
    if ctx.invoked_subcommand is None:
        try:
            asyncio.run(_serve(config_path))
        except KeyboardInterrupt:
            pass


@cli.command("list")
@click.pass_context
def list_tasks(ctx: click.Context) -> None:
    """列出已注册任务。"""
    autodiscover()
    cfg = load_config(ctx.obj["config"])
    for name in task_names():
        tcfg = cfg.tasks.get(name)
        state = "已配置" if tcfg else "未配置（不会自动执行）"
        click.echo(f"{name:20} {tcfg.cron if tcfg else '-':16} {state}")


@cli.command("run")
@click.argument("task")
@click.option("--dry", is_flag=True, help="只打印，不发送")
@click.pass_context
def run_task(ctx: click.Context, task: str, dry: bool) -> None:
    """立即执行一个任务。"""
    rc = asyncio.run(_run_once(ctx.obj["config"], task, dry))
    ctx.exit(rc)


def main() -> None:
    cli(prog_name="mybot")


if __name__ == "__main__":
    main()
