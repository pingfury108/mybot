"""souti 服务健康巡检：定时探测 /status，按档位变化推送。

档位：
  ok      —— 健康
  warn    —— 上游抖动/降级信号
  crit    —— 服务侧确定异常（含连接被拒绝、identity 失效）
  unknown —— 本机网络问题导致探测不可用（不冒充服务故障）

搜题活动（是否有真实用户在用）单独跟踪，用于决定告警严重性：
有流量时异常 = 正在影响用户，无流量时只作提醒。
"""

from __future__ import annotations

import errno
import time
from typing import Any

import aiohttp

from ..models import TaskContext, TaskResult
from ..notifier import esc
from ..registry import task

STATE_KEY = "souti:state"
LEVEL_ORDER = {"ok": 0, "warn": 1, "unknown": 2, "crit": 3}
BAD_OUTCOMES = ("degraded", "upstream_error", "network_error")
ALERTED = ("warn", "crit", "unknown")
HIST_MAX = 120


async def fetch_status(base_url: str, timeout: float = 5.0) -> dict[str, Any]:
    url = base_url.rstrip("/") + "/status"
    # 内网直连：trust_env=False 保证不吃环境变量里的 HTTP(S)_PROXY
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=timeout), trust_env=False
    ) as session:
        async with session.get(url) as resp:
            resp.raise_for_status()
            return await resp.json()


def classify_error(exc: BaseException) -> str:
    """service = 服务侧确定异常；network = 本机/链路问题。"""
    if isinstance(exc, aiohttp.ClientResponseError):
        return "service"
    if isinstance(exc, aiohttp.ClientConnectorError):
        cause = exc.os_error
        if isinstance(cause, OSError) and cause.errno == errno.ECONNREFUSED:
            return "service"  # 端口通、进程没起
        return "network"  # EHOSTUNREACH / ENETUNREACH / 路由问题
    return "network"


def _zyb(snap: dict[str, Any] | None) -> dict[str, Any]:
    return ((snap or {}).get("providers") or {}).get("zyb") or {}


def freshness(zyb: dict[str, Any], now: int, window_min: int) -> str:
    """搜题证据的新鲜度：fresh（窗口内有搜题）/ idle（无流量，信号陈旧）/ unknown（无任何数据）。

    优先用服务端 stale / last_search_age_s 字段；旧版服务端缺字段时用 last_search.at 自算。
    """
    if "stale" in zyb:  # 新版服务端
        if zyb.get("stale"):
            return "idle"
        age = zyb.get("last_search_age_s")
        if age is not None:
            return "fresh" if int(age) <= window_min * 60 else "idle"
        return "idle"  # stale=False + age=None：刚重启零流量，无证据
    at = (zyb.get("last_search") or {}).get("at")  # 旧版服务端
    if at is None:
        return "unknown"
    return "fresh" if now - int(at) <= window_min * 60 else "idle"


def _age_of(zyb: dict[str, Any], now: int) -> int | None:
    """最近一次搜题距今秒数。优先服务端 last_search_age_s，避免时钟偏差。"""
    age = zyb.get("last_search_age_s")
    if age is not None:
        return int(age)
    at = (zyb.get("last_search") or {}).get("at")
    return now - int(at) if at else None


def _is_healthy(snap: dict[str, Any] | None) -> bool:
    if snap is None:
        return False
    return bool(snap.get("healthy", True)) and bool(_zyb(snap).get("healthy", True))


def update_search_state(prev: dict, snap: dict[str, Any] | None, now: int, window_min: int) -> dict:
    """把本次采样追加进小窗口。探测失败时保持原状。"""
    if snap is None:
        return dict(prev or {})

    zyb = _zyb(snap)
    stats = zyb.get("stats") or {}
    total = int(stats.get("total") or 0)
    last_at = (zyb.get("last_search") or {}).get("at")

    hist = [list(h) for h in (prev.get("hist") or [])]
    # 服务重启后累计可能归零，不能当成负增长
    reset = bool(hist) and total < int(prev.get("total") or 0)
    if reset:
        hist = []
    hist.append([now, total])
    hist = [h for h in hist if now - h[0] <= window_min * 60][-HIST_MAX:]

    return {
        "last_at": last_at if last_at is not None else prev.get("last_at"),
        "total": total,
        "hist": hist,
        "reset": reset,
    }


def search_summary(
    search: dict,
    now: int,
    active_minutes: int,
    window_min: int,
    zyb: dict[str, Any] | None = None,
) -> dict:
    """算「最近有没有人在搜题」。优先服务端 last_search_age_s，免时钟偏差。"""
    hist = search.get("hist") or []
    delta = int(hist[-1][1] - hist[0][1]) if len(hist) >= 2 else 0
    span = min(window_min, max(1, (now - int(hist[0][0])) // 60)) if len(hist) >= 2 else 0
    since_last = _age_of(zyb or {}, now)
    if since_last is None:
        last_at = search.get("last_at")
        since_last = (now - int(last_at)) if last_at else None
    active = bool(delta > 0 or (since_last is not None and since_last < active_minutes * 60))
    return {
        "since_last": since_last,
        "delta": delta,
        "span": span,
        "active": active,
        "reset": bool(search.get("reset")),
    }


def fmt_activity(summary: dict) -> str:
    if summary["since_last"] is None:
        return "本次启动后无搜题"
    ago = _fmt_duration(summary["since_last"])
    if summary["delta"] > 0:
        return f"{ago}前 · 近 {summary['span']} 分钟 +{summary['delta']}"
    if summary["span"] >= 2:
        return f"{ago}前 · 期间无新增"
    return f"{ago}前"


def _blank_daily(date: str) -> dict:
    return {
        "date": date,
        "searches": 0,
        "ok": 0,
        "degraded": 0,
        "err_identity": 0,
        "err_other": 0,
        "samples": 0,
        "bad_samples": 0,
        "unhealthy": 0,   # 服务自己报 unhealthy（新鲜失败流量）
        "probe_fail": 0,  # 我们连不上 /status
        "stale_samples": 0,  # 无流量（健康未知）
        "max_latency": 0,
    }


def update_daily(
    prev_daily: dict | None,
    prev_snap: dict[str, Any] | None,
    snap: dict[str, Any] | None,
    today: str,
    idle: bool = False,
) -> tuple[dict, dict | None]:
    """按天累加使用情况。返回 (当日桶, 跨天时的昨日收口)。

    用逐次增量累加而不是 total - 日初：服务重启后 total 归零也不会算错。
    """
    prev_daily = dict(prev_daily or {})
    yesterday = None
    if prev_daily.get("date") != today:
        if prev_daily.get("samples"):
            yesterday = prev_daily
        daily = _blank_daily(today)
    else:
        daily = {**_blank_daily(today), **prev_daily}

    if snap is None:
        return daily, yesterday

    zyb = _zyb(snap)
    stats = zyb.get("stats") or {}
    prev_stats = _zyb(prev_snap).get("stats") or {}

    if prev_snap is not None:  # 没有基线（首次采样）就不计增量

        def delta(key: str) -> int:
            cur, old = int(stats.get(key) or 0), int(prev_stats.get(key) or 0)
            return max(0, cur - old)  # 重置时算 0

        daily["searches"] += delta("total")
        daily["ok"] += delta("ok")
        daily["degraded"] += delta("degraded_final")
        daily["err_identity"] += delta("err_identity")
        daily["err_other"] += delta("err_other")

    daily["samples"] += 1
    if idle:
        daily["stale_samples"] += 1
    if not _is_healthy(snap):
        daily["bad_samples"] += 1
        daily["unhealthy"] += 1
    lat = (zyb.get("last_search") or {}).get("latency_ms")
    if lat:
        daily["max_latency"] = max(int(daily["max_latency"]), int(lat))
    return daily, yesterday


def evaluate(
    snap: dict[str, Any] | None,
    prev_snap: dict[str, Any] | None,
    streak: int,
    alert_after: int,
    fail_kind: str = "network",
    warn_after: int = 2,
    mode: str = "fresh",
    window_min: int = 10,
    now: int | None = None,
) -> tuple[str, list[str]]:
    """纯函数：快照 → (档位, 原因列表)。

    mode=freshness（fresh/idle/unknown）：无流量时 consecutive_fail/outcome 是陈旧值，
    不得作为告警依据——这是「服务没挂但没人用」与「真故障」的分界线。
    """
    if snap is None:
        if fail_kind == "service":
            level = "crit" if streak >= alert_after else "warn"
            return level, [f"连接被拒绝（连续 {streak} 次）"]
        return "unknown", [f"本机到目标不可达（连续 {streak} 次）"]

    zyb = _zyb(snap)
    if zyb.get("identity_invalid"):
        return "crit", ["token10 失效（identity_invalid=true）"]

    reasons: list[str] = []
    level = "ok"

    if not _is_healthy(snap):
        if streak >= alert_after:
            level = "crit"
            reasons.append(f"healthy=false（连续 {streak} 次）")
        elif streak >= warn_after:
            level = "warn"
            reasons.append(f"healthy=false（连续 {streak} 次）")
        # streak==1：单点抖动，静默

    fresh = mode == "fresh"
    if fresh and zyb.get("consecutive_fail", 0) > 0:
        level = max(level, "warn", key=LEVEL_ORDER.get)
        reasons.append(f"consecutive_fail={zyb['consecutive_fail']}")

    outcome = (zyb.get("last_search") or {}).get("outcome")
    if fresh and outcome in BAD_OUTCOMES:
        level = max(level, "warn", key=LEVEL_ORDER.get)
        reasons.append(f"last_search={outcome}")

    stats = zyb.get("stats") or {}
    prev_stats = _zyb(prev_snap).get("stats") or {}
    for key in ("degraded_final", "err_other"):
        cur, old = stats.get(key, 0), prev_stats.get(key)
        if old is not None and cur > old:
            level = max(level, "warn", key=LEVEL_ORDER.get)
            reasons.append(f"{key} +{cur - old}")

    return level, reasons


def decide_notify(
    prev_level: str,
    level: str,
    streak: int,
    notified_level: str,
    bad_seconds: int,
    cooldown_s: int,
    last_notified: int,
    now: int,
    unknown_after: int,
    min_bad_seconds: int,
    force: bool = False,
    active: bool = True,
    quiet_when_idle: bool = False,
) -> tuple[bool, str | None]:
    """是否推送 + 从哪个档位恢复（恢复时用）。"""
    if force:
        return True, prev_level if level == "ok" and prev_level != "ok" else None

    if level == "ok":
        if prev_level == "ok":
            return False, None
        # 恢复：必须「确实推送过告警」且「异常持续够久」，避免闪断噪音
        if notified_level in ALERTED and bad_seconds >= min_bad_seconds:
            return True, prev_level
        return False, None

    # 无人使用时的 warn 只记日志，不打扰
    if level == "warn" and quiet_when_idle and not active:
        return False, None

    if level == "unknown" and streak < unknown_after:
        return False, None
    if level != prev_level:
        return True, None
    return now - last_notified >= cooldown_s, None


def _fmt_duration(seconds: int) -> str:
    if seconds < 60:
        return f"{seconds} 秒"
    if seconds < 3600:
        return f"{seconds // 60} 分钟"
    return f"{seconds // 3600} 小时 {seconds % 3600 // 60} 分钟"


def render(
    level: str,
    snap: dict[str, Any] | None,
    reasons: list[str],
    streak: int,
    since: int | None,
    base_url: str,
    recovered_from: str | None = None,
    err: str = "",
    activity_text: str = "",
    active: bool = True,
) -> TaskResult:
    if recovered_from == "unknown":
        icon, title = "⚠️", "souti 探测已恢复（期间服务状态未知）"
    elif recovered_from:
        icon, title = "✅", "souti 已恢复"
    elif level == "ok":
        icon, title = "✅", "souti 正常"
    elif level == "unknown":
        icon, title = "⚠️", "souti 探测异常（本机网络）"
    else:
        icon = {"warn": "⚠️", "crit": "🚨"}[level]
        title = "souti 异常（有人在使用）" if active else "souti 异常（近期无人使用）"

    head = f"<code>{esc(base_url)}</code>"
    if since:
        elapsed = max(0, int(time.time()) - since)
        if recovered_from or elapsed >= 60:
            label = "异常持续" if recovered_from else "已持续"
            head += f"  |  {label} {_fmt_duration(elapsed)}"

    if snap is None:
        body = f"{head}\n\n探测失败，连续 {streak} 次拿不到 /status。"
        if activity_text:
            body += f"\n搜题      {esc(activity_text)}"
        if err:
            body += f"\n<pre>{esc(err[:300])}</pre>"
        body += (
            "\n👉 本机到目标不可达，先查本机网络/VPN/路由；"
            "服务是否受影响此时无法判断"
        )
        return TaskResult(title=f"{icon} {title}", body=body)

    zyb = _zyb(snap)
    last_search = zyb.get("last_search") or {}
    last_error = zyb.get("last_error") or {}
    identity = zyb.get("identity") or {}
    stats = zyb.get("stats") or {}
    count = last_search.get("count")

    lines = [
        head,
        "",
        f"健康      <b>{str(_is_healthy(snap)).lower()}</b>   连续失败  <b>{zyb.get('consecutive_fail', 0)}</b>",
    ]
    if activity_text:
        lines.append(f"搜题      {esc(activity_text)}")
    lines.append(
        f"最近搜题  <b>{last_search.get('outcome') or '-'}</b>  ·  {last_search.get('latency_ms') or '-'}ms"
        f"  ·  count={count if count is not None else '-'}"
    )
    if last_error and level != "ok":  # 成功后 last_error 不清空，正常态不展示避免误读
        lines.append(
            f"最近错误  errno={last_error.get('errno')}  {esc(str(last_error.get('errstr') or ''))}"
        )
    lines.append(
        f"身份      <code>{esc(str(identity.get('token10_masked') or '-'))}</code>"
        f"  vc={esc(str(identity.get('vc') or '-'))} ({esc(str(identity.get('vcname') or '-'))})"
        f"  source={esc(str(identity.get('source') or '-'))}"
    )
    lines.append(
        "累计      total {total} · ok {ok} · degraded_final {degraded_final}"
        " · err_identity {err_identity} · err_other {err_other}".format(
            total=stats.get("total", 0),
            ok=stats.get("ok", 0),
            degraded_final=stats.get("degraded_final", 0),
            err_identity=stats.get("err_identity", 0),
            err_other=stats.get("err_other", 0),
        )
    )
    uptime = snap.get("uptime_s")
    if uptime is not None:
        up = int(uptime)
        lines.append(
            f"服务      <b>{_fmt_duration(up)}前刚重启</b>" if up < 600 else f"服务      uptime {_fmt_duration(up)}"
        )

    if reasons:
        lines += ["", "👉 " + "；".join(esc(r) for r in reasons)]
    if recovered_from == "unknown":
        lines += ["", "<i>异常期间本机网络不通，告警可能未送达，请核对服务日志</i>"]
    hint = last_error.get("hint")
    if hint and level != "ok":
        lines.append(f"<i>{esc(str(hint))}</i>")

    return TaskResult(title=f"{icon} {title}", body="\n".join(lines))


def _mark_delivered(ctx: TaskContext, level: str, now: int) -> None:
    """消息确认送达后才记 notified_*；未送达则下轮继续重试。"""
    st = ctx.store.get_state(STATE_KEY) or {}
    st["notified_at"] = now
    st["notified_level"] = level
    ctx.store.set_state(STATE_KEY, st)


@task("souti_watch")
async def souti_watch(ctx: TaskContext) -> TaskResult | None:
    opts = ctx.options
    base_url = str(opts.get("base_url") or "").strip()
    if not base_url:
        raise ValueError("souti_watch 缺少 options.base_url")

    alert_after = int(opts.get("alert_after_fails", 3))
    warn_after = int(opts.get("warn_after_fails", 2))
    unknown_after = int(opts.get("unknown_after_fails", 2))
    min_bad = int(opts.get("min_bad_seconds", 180))
    cooldown_s = int(opts.get("cooldown_seconds", 300))
    window_min = int(opts.get("activity_window_minutes", 10))
    active_min = int(opts.get("active_threshold_minutes", 10))
    quiet_when_idle = bool(opts.get("quiet_when_idle", True))
    force = bool(opts.get("always_notify", False))
    timeout = float(opts.get("timeout_s", 5))

    state = ctx.store.get_state(STATE_KEY) or {}
    prev_level = str(state.get("level") or "ok")
    prev_streak = int(state.get("streak") or 0)
    prev_snap = state.get("snapshot")
    prev_since = state.get("since")
    notified_at = int(state.get("notified_at") or 0)
    notified_level = str(state.get("notified_level") or "")

    snap: dict[str, Any] | None = None
    err, kind = "", "network"
    try:
        snap = await fetch_status(base_url, timeout)
    except Exception as e:  # noqa: BLE001 - 探测失败本身就是一种状态
        err = f"{type(e).__name__}: {e}"
        kind = classify_error(e)
        ctx.logger.warning("souti 探测失败(%s): %s", kind, err)

    now = int(time.time())
    zyb = _zyb(snap)
    mode = freshness(zyb, now, window_min) if snap else "unknown"
    search = update_search_state(state.get("search") or {}, snap, now, window_min)
    summary = search_summary(search, now, active_min, window_min, zyb)
    activity_text = fmt_activity(summary)

    today = time.strftime("%Y-%m-%d")
    daily, yesterday = update_daily(
        state.get("daily"), prev_snap, snap, today, idle=(mode == "idle")
    )

    streak = 0 if _is_healthy(snap) else prev_streak + 1
    level, reasons = evaluate(
        snap, prev_snap, streak, alert_after, kind, warn_after, mode, window_min, now
    )

    bad_seconds = now - int(prev_since) if prev_since else 0
    notify, recovered_from = decide_notify(
        prev_level=prev_level,
        level=level,
        streak=streak,
        notified_level=notified_level,
        bad_seconds=bad_seconds,
        cooldown_s=cooldown_s,
        last_notified=notified_at,
        now=now,
        unknown_after=unknown_after,
        min_bad_seconds=min_bad,
        force=force,
        active=summary["active"],
        quiet_when_idle=quiet_when_idle,
    )

    if level == "ok":
        since = None
    elif prev_level == "ok" or not prev_since:
        since = now
    else:
        since = prev_since

    if not ctx.dry_run:  # dry run 不污染状态，避免掩盖真实告警
        ctx.store.set_state(
            STATE_KEY,
            {
                "level": level,
                "streak": streak,
                "since": since,
                # notified_* 只在「真的送达」后由 on_delivered 更新，
                # 送达失败则保持原值 -> 下一轮会重试推送
                "notified_at": notified_at,
                "notified_level": notified_level,
                "snapshot": snap if snap is not None else prev_snap,
                "search": search,
                "daily": daily,
                "yesterday": yesterday or state.get("yesterday") or {},
                "last_err": err or state.get("last_err") or "",
            },
        )

    if not notify:
        ctx.logger.info(
            "souti 档位 %s（静默，%s）", level, "活跃" if summary["active"] else "无流量"
        )
        return None

    ctx.logger.info(
        "souti 档位 %s → 推送（%s；%s）",
        level,
        "；".join(reasons) or f"恢复自 {recovered_from}",
        activity_text,
    )
    result = render(
        level,
        snap,
        reasons,
        streak,
        prev_since if recovered_from else since,
        base_url,
        recovered_from,
        err,
        activity_text,
        summary["active"],
    )
    result.on_delivered = lambda _msg_id: _mark_delivered(ctx, level, now)
    return result
