"""souti 使用日报：每天固定时间推一条昨日概况。

数据来自 souti_watch 维护的日桶（kv 里的 daily/yesterday），本任务只读不写。
"""

from __future__ import annotations

from typing import Any

from ..models import TaskContext, TaskResult
from ..notifier import esc
from ..registry import task
from .souti_watch import STATE_KEY, _fmt_duration, _is_healthy, _zyb, fetch_status


def _rate(samples: int, bad: int) -> float:
    return (samples - bad) / samples * 100 if samples else 0.0


def render_daily(day: dict, snap: dict[str, Any] | None, base_url: str) -> TaskResult:
    date = str(day.get("date") or "-")
    samples = int(day.get("samples") or 0)
    bad = int(day.get("bad_samples") or 0)
    searches = int(day.get("searches") or 0)

    title = f"📊 souti 日报 · {date[5:]}" if len(date) >= 10 else "📊 souti 日报"
    head = f"<code>{esc(base_url)}</code>"

    if not samples:
        body = (
            f"{head}\n\n昨日无采样数据（监控未运行或服务整日不可达）。\n"
            "👉 若 bot 当时在运行，说明探测一直失败，查日志"
        )
        return TaskResult(title=title, body=body)

    lines = [
        head,
        "",
        f"搜题      <b>{searches}</b> 次 · ok {day.get('ok', 0)} · 降级 {day.get('degraded', 0)}"
        f" · 身份错误 {day.get('err_identity', 0)} · 其他 {day.get('err_other', 0)}",
    ]
    if day.get("max_latency"):
        lines.append(f"延迟      最高 {day['max_latency']}ms")
    lines.append(f"健康      <b>{_rate(samples, bad):.1f}%</b>（异常 {bad} / {samples} 次采样）")

    if snap is not None:
        zyb = _zyb(snap)
        identity = zyb.get("identity") or {}
        last_search = zyb.get("last_search") or {}
        lines.append(
            f"身份      <code>{esc(str(identity.get('token10_masked') or '-'))}</code>"
            f"  vc={esc(str(identity.get('vc') or '-'))} ({esc(str(identity.get('vcname') or '-'))})"
        )
        if last_search.get("at"):
            lines.append(f"当前      {'健康' if _is_healthy(snap) else '不健康'}"
                         f" · 最近搜题 {esc(str(last_search.get('outcome') or '-'))}")
        uptime = snap.get("uptime_s")
        if uptime is not None:
            lines.append(f"服务      uptime {_fmt_duration(int(uptime))}")

    if searches == 0:
        lines += ["", "<i>昨日没有任何搜题记录</i>"]

    return TaskResult(title=title, body="\n".join(lines))


@task("souti_daily")
async def souti_daily(ctx: TaskContext) -> TaskResult | None:
    opts = ctx.options
    base_url = str(opts.get("base_url") or "").strip()
    if not base_url:
        raise ValueError("souti_daily 缺少 options.base_url")

    state = ctx.store.get_state(STATE_KEY) or {}
    day = state.get("yesterday") or {}
    if not day.get("date"):
        ctx.logger.warning("souti_daily 没有昨日数据，跳过")
        return None

    snap: dict[str, Any] | None = None
    try:
        snap = await fetch_status(base_url, float(opts.get("timeout_s", 5)))
    except Exception as e:  # noqa: BLE001 - 当前探测失败不该导致日报发不出去
        ctx.logger.warning("日报附带快照失败: %s", e)

    ctx.logger.info(
        "souti 日报 %s：搜题 %s 次，采样 %s 次",
        day.get("date"),
        day.get("searches"),
        day.get("samples"),
    )
    return render_daily(day, snap, base_url)
