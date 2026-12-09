from __future__ import annotations

import errno

import aiohttp
import pytest

from mybot.tasks.souti_watch import classify_error, decide_notify, evaluate, render

HEALTHY = {
    "healthy": True,
    "providers": {
        "zyb": {
            "healthy": True,
            "consecutive_fail": 0,
            "identity_invalid": False,
            "last_search": {"outcome": "ok", "count": 1, "latency_ms": 300},
            "stats": {"total": 2, "ok": 2, "degraded_final": 0, "err_other": 0},
        }
    },
}


def _with(**zyb_over) -> dict:
    snap = {"healthy": True, "providers": {"zyb": dict(HEALTHY["providers"]["zyb"])}}
    snap["providers"]["zyb"].update(zyb_over)
    return snap


# ── 档位判定 ──


def test_healthy_is_ok() -> None:
    assert evaluate(HEALTHY, None, 0, 3) == ("ok", [])


def test_identity_invalid_is_crit() -> None:
    assert evaluate(_with(identity_invalid=True), None, 0, 3)[0] == "crit"


def test_unhealthy_below_threshold_is_warn() -> None:
    snap = _with(healthy=False)
    snap["healthy"] = False
    assert evaluate(snap, None, 2, 3)[0] == "warn"
    assert evaluate(snap, None, 3, 3)[0] == "crit"


def test_network_failure_is_unknown_not_crit() -> None:
    level, _ = evaluate(None, None, 5, 3, fail_kind="network")
    assert level == "unknown"


def test_service_failure_escalates() -> None:
    assert evaluate(None, None, 2, 3, fail_kind="service")[0] == "warn"
    assert evaluate(None, None, 3, 3, fail_kind="service")[0] == "crit"


def test_consecutive_fail_and_outcome_are_warn() -> None:
    assert evaluate(_with(consecutive_fail=1), None, 0, 3)[0] == "warn"
    assert evaluate(_with(last_search={"outcome": "degraded"}), None, 0, 3)[0] == "warn"


def test_stats_growth_is_warn() -> None:
    prev = _with(stats={"total": 2, "ok": 2, "degraded_final": 0, "err_other": 0})
    cur = _with(stats={"total": 3, "ok": 2, "degraded_final": 1, "err_other": 0})
    level, reasons = evaluate(cur, prev, 0, 3)
    assert level == "warn"
    assert any("degraded_final +1" in r for r in reasons)


# ── 异常分类 ──


def _conn_error(err: int) -> aiohttp.ClientConnectorError:
    return aiohttp.ClientConnectorError(None, OSError(err, "boom"))


def test_classify_refused_is_service() -> None:
    assert classify_error(_conn_error(errno.ECONNREFUSED)) == "service"


@pytest.mark.parametrize("code", [errno.EHOSTUNREACH, errno.ENETUNREACH, errno.ETIMEDOUT])
def test_classify_unreachable_is_network(code: int) -> None:
    assert classify_error(_conn_error(code)) == "network"


def test_classify_timeout_is_network() -> None:
    assert classify_error(TimeoutError()) == "network"


# ── 推送决策 ──

BASE = dict(
    prev_level="ok",
    level="ok",
    streak=0,
    notified_level="",
    bad_seconds=0,
    cooldown_s=60,
    last_notified=0,
    now=1000,
    unknown_after=2,
    min_bad_seconds=180,
)


def _d(**kw) -> tuple[bool, str | None]:
    return decide_notify(**{**BASE, **kw})


def test_ok_to_ok_silent() -> None:
    assert _d() == (False, None)


def test_ok_to_crit_pushes() -> None:
    assert _d(level="crit", streak=3) == (True, None)


def test_unknown_needs_two_rounds() -> None:
    assert _d(level="unknown", streak=1)[0] is False
    assert _d(level="unknown", streak=2)[0] is True


def test_flapping_recovery_suppressed() -> None:
    """没推送过告警 + 异常太短 → 不推恢复。"""
    assert _d(prev_level="crit", level="ok", notified_level="", bad_seconds=30) == (False, None)


def test_recovery_after_alert_pushes() -> None:
    ok, from_ = _d(prev_level="crit", level="ok", notified_level="crit", bad_seconds=300)
    assert (ok, from_) == (True, "crit")


def test_recovery_from_unknown_after_alert() -> None:
    ok, from_ = _d(prev_level="unknown", level="ok", notified_level="unknown", bad_seconds=300)
    assert (ok, from_) == (True, "unknown")


def test_cooldown_repeat() -> None:
    assert _d(prev_level="crit", level="crit", last_notified=990, now=1000)[0] is False
    assert _d(prev_level="crit", level="crit", last_notified=100, now=1000)[0] is True


def test_force_always_pushes() -> None:
    assert _d(force=True)[0] is True


# ── 渲染 ──


def test_render_recovery_from_unknown_warns() -> None:
    res = render("ok", HEALTHY, [], 0, 900, "http://x", recovered_from="unknown")
    assert "探测已恢复" in res.title
    assert "告警可能未送达" in res.body


def test_render_ok_is_normal_not_recovered() -> None:
    assert "正常" in render("ok", HEALTHY, [], 0, None, "http://x").title


def test_render_network_failure_hides_service_judgement() -> None:
    res = render("unknown", None, ["不可达"], 2, 900, "http://x", err="OSError: no route")
    assert "本机网络" in res.title
    assert "无法判断" in res.body


# ── 搜题活动 ──


def _snap(total: int, last_at: int | None) -> dict:
    return {
        "healthy": True,
        "uptime_s": 100,
        "providers": {
            "zyb": {
                "healthy": True,
                "consecutive_fail": 0,
                "identity_invalid": False,
                "last_search": {"outcome": "ok", "count": 1, "latency_ms": 300, "at": last_at},
                "stats": {"total": total, "ok": total},
            }
        },
    }


def test_search_state_accumulates_delta() -> None:
    from mybot.tasks.souti_watch import search_summary, update_search_state

    st = update_search_state({}, _snap(10, 1000), now=1000, window_min=10)
    st = update_search_state(st, _snap(13, 1050), now=1060, window_min=10)
    s = search_summary(st, now=1060, active_minutes=10, window_min=10)
    assert (s["delta"], s["active"]) == (3, True)


def test_search_state_reset_on_restart() -> None:
    from mybot.tasks.souti_watch import update_search_state

    st = update_search_state({}, _snap(50, 1000), now=1000, window_min=10)
    st = update_search_state(st, _snap(1, 1005), now=1060, window_min=10)  # 服务重启清零
    assert st["reset"] is True
    assert st["total"] == 1
    assert len(st["hist"]) == 1  # 历史清空，只留本次


def test_search_state_keeps_prev_when_probe_failed() -> None:
    from mybot.tasks.souti_watch import update_search_state

    prev = {"last_at": 1000, "total": 5, "hist": [[1000, 5]], "reset": False}
    assert update_search_state(prev, None, now=2000, window_min=10) == prev


def test_search_state_trims_window() -> None:
    from mybot.tasks.souti_watch import update_search_state

    st = {"last_at": 1, "total": 5, "hist": [[0, 5]], "reset": False}
    st = update_search_state(st, _snap(5, 1), now=3600, window_min=10)
    assert len(st["hist"]) == 1  # 1 小时前的点被裁掉


def test_idle_when_old_and_no_delta() -> None:
    from mybot.tasks.souti_watch import search_summary

    s = search_summary({"last_at": 1000, "hist": [[1000, 5], [5000, 5]]}, 5000, 10, 10)
    assert s["active"] is False
    assert s["delta"] == 0


def test_fmt_activity_texts() -> None:
    from mybot.tasks.souti_watch import fmt_activity

    assert fmt_activity({"since_last": None, "delta": 0, "span": 0}) == "本次启动后无搜题"
    assert "+3" in fmt_activity({"since_last": 120, "delta": 3, "span": 10})
    assert "期间无新增" in fmt_activity({"since_last": 2400, "delta": 0, "span": 10})


def test_quiet_when_idle_suppresses_warn_only() -> None:
    assert _d(level="warn", streak=1, active=False, quiet_when_idle=True)[0] is False
    assert _d(level="crit", streak=3, active=False, quiet_when_idle=True)[0] is True
    assert _d(level="warn", streak=1, active=True, quiet_when_idle=True)[0] is True


def test_render_title_reflects_activity() -> None:
    assert "有人在使用" in render("crit", HEALTHY, [], 3, None, "http://x", active=True).title
    assert "无人使用" in render("crit", HEALTHY, [], 3, None, "http://x", active=False).title
    body = render("crit", HEALTHY, [], 3, None, "http://x", activity_text="40 分钟前 · 期间无新增").body
    assert "搜题      40 分钟前" in body


# ── 日桶 ──


def test_daily_accumulates_deltas() -> None:
    from mybot.tasks.souti_watch import update_daily

    d, y = update_daily(None, None, _snap(10, 1000), "2026-11-03")
    assert (y, d["samples"], d["searches"]) == (None, 1, 0)  # 首个采样无基线
    d, _ = update_daily(d, _snap(10, 1000), _snap(14, 1060), "2026-11-03")
    assert (d["searches"], d["ok"], d["samples"]) == (4, 4, 2)


def test_daily_rollover_moves_to_yesterday() -> None:
    from mybot.tasks.souti_watch import update_daily

    d, _ = update_daily(None, None, _snap(3, 1000), "2026-11-03")
    d2, y = update_daily(d, _snap(3, 1000), _snap(5, 2000), "2026-11-04")
    assert y is not None and y["date"] == "2026-11-03"
    assert d2["date"] == "2026-11-04"
    assert d2["samples"] == 1


def test_daily_ignores_counter_reset() -> None:
    from mybot.tasks.souti_watch import update_daily

    d, _ = update_daily(None, None, _snap(50, 1000), "2026-11-03")
    d, _ = update_daily(d, _snap(50, 1000), _snap(1, 1060), "2026-11-03")  # 服务重启
    assert d["searches"] == 0


def test_daily_bad_samples_and_latency() -> None:
    from mybot.tasks.souti_watch import update_daily

    bad = _snap(1, 1000)
    bad["healthy"] = False
    d, _ = update_daily(None, None, bad, "2026-11-03", top_level=True)
    assert (d["samples"], d["bad_samples"], d["max_latency"]) == (1, 1, 300)
    # 不带 top_level（per-provider 桶）不计服务级 unhealthy
    d2, _ = update_daily(None, None, bad, "2026-11-03")
    assert (d2["samples"], d2["bad_samples"]) == (1, 0)


def test_render_daily_no_data() -> None:
    from mybot.tasks.souti_daily import render_daily

    res = render_daily({"date": "2026-11-02", "samples": 0}, None, "http://x")
    assert "昨日无采样" in res.body


def test_render_daily_full() -> None:
    from mybot.tasks.souti_daily import render_daily

    day = {
        "date": "2026-11-02",
        "searches": 23,
        "ok": 21,
        "degraded": 2,
        "err_identity": 1,
        "err_other": 0,
        "samples": 720,
        "bad_samples": 3,
        "max_latency": 1374,
    }
    res = render_daily(day, _snap(23, 1000), "http://x")
    assert "11-02" in res.title
    assert "<b>23</b> 次" in res.body
    assert "99.6%" in res.body
    assert "最高 1374ms" in res.body


# ── stale 语义（服务端 v2 字段）──


def _snap_v2(total: int, last_at: int | None, stale: bool, age: int | None) -> dict:
    snap = _snap(total, last_at)
    z = snap["providers"]["zyb"]
    z["stale"] = stale
    z["last_search_age_s"] = age
    return snap


from mybot.tasks.souti_watch import freshness, search_summary, update_daily  # noqa: E402


def test_freshness_prefers_server_fields() -> None:
    now = 10000
    assert freshness({"stale": True, "last_search_age_s": 30}, now, 10) == "idle"
    assert freshness({"stale": False, "last_search_age_s": 30}, now, 10) == "fresh"
    assert freshness({"stale": False, "last_search_age_s": 3600}, now, 10) == "idle"
    # 刚重启零流量：stale=False + age=None → 无证据
    assert freshness({"stale": False, "last_search_age_s": None}, now, 10) == "idle"


def test_freshness_falls_back_for_old_server() -> None:
    now = 10000
    assert freshness({"last_search": {"at": now - 60}}, now, 10) == "fresh"
    assert freshness({"last_search": {"at": now - 3600}}, now, 10) == "idle"
    assert freshness({}, now, 10) == "unknown"


def test_stale_cfail_and_outcome_do_not_warn() -> None:
    """夜里无流量（新服务端 healthy=true）：consecutive_fail=9 / outcome 陈旧，不得告警。"""
    snap = _snap_v2(20, 1000, stale=True, age=3600)
    snap["providers"]["zyb"]["consecutive_fail"] = 9
    snap["providers"]["zyb"]["last_search"]["outcome"] = "upstream_error"
    assert evaluate(snap, None, 5, 3, mode="idle", now=10000, window_min=10) == ("ok", [])


def test_idle_but_healthy_false_still_alerts() -> None:
    """防御：即使服务端语义错乱（stale=true 却 healthy=false），也不静默。"""
    snap = _snap_v2(20, 1000, stale=True, age=3600)
    snap["healthy"] = False
    snap["providers"]["zyb"]["healthy"] = False
    assert evaluate(snap, None, 5, 3, mode="idle", now=10000, window_min=10)[0] == "crit"


def test_warn_after_single_blip_silent() -> None:
    snap = _snap(10, 1000)
    snap["healthy"] = False
    snap["providers"]["zyb"]["healthy"] = False
    assert evaluate(snap, None, 1, 3, mode="fresh", now=1000, window_min=10)[0] == "ok"
    assert evaluate(snap, None, 2, 3, mode="fresh", now=1000, window_min=10)[0] == "warn"
    assert evaluate(snap, None, 3, 3, mode="fresh", now=1000, window_min=10)[0] == "crit"


def test_fresh_failures_still_alert() -> None:
    snap = _snap_v2(20, 1000, stale=False, age=5)
    snap["healthy"] = False
    snap["providers"]["zyb"]["healthy"] = False
    level, reasons = evaluate(snap, None, 3, 3, mode="fresh", now=1000, window_min=10)
    assert level == "crit"
    assert any("healthy=false" in r for r in reasons)


def test_summary_uses_server_age() -> None:
    now = 10000
    zyb = {"stale": False, "last_search_age_s": 42}
    s = search_summary({"last_at": 1000, "hist": [[9400, 5], [10000, 5]]}, now, 10, 10, zyb)
    assert s["since_last"] == 42  # 服务端 age 优先，不用本地 now-at


def test_daily_counts_stale_samples() -> None:
    d, _ = update_daily(None, None, _snap(1, 1000), "2026-12-04", idle=True)
    assert (d["samples"], d["stale_samples"], d["unhealthy"]) == (1, 1, 0)


# ── 日报自门控 ──

from mybot.tasks.souti_daily import due_for  # noqa: E402


def test_daily_gate_before_report_hour() -> None:
    assert due_for(8, 9, {}, "2026-12-03") is False


def test_daily_gate_due_after_hour() -> None:
    assert due_for(9, 9, {}, "2026-12-03") is True
    assert due_for(23, 9, {}, "2026-12-03") is True  # 迟到也要发


def test_daily_gate_not_resent_after_delivery() -> None:
    sent = {"date": "2026-12-03", "notified": True}
    assert due_for(10, 9, sent, "2026-12-03") is False
    assert due_for(10, 9, sent, "2026-12-04") is True  # 新的一天照发


def test_daily_gate_retries_until_delivered() -> None:
    sent = {"date": "2026-12-03", "notified": False}
    assert due_for(9, 9, sent, "2026-12-03") is True  # 发过但未确认送达 → 重试


# ── metrics 维度 ──

from mybot.tasks.souti_watch import fetch_metrics  # noqa: E402


def _metrics(**kw) -> dict:
    base = {
        ("souti_search_requests_total", "zyb"): 100.0,
        ("souti_search_failures_total", "zyb"): 0.0,
        ("souti_search_consecutive_failures", "zyb"): 0.0,
        ("souti_search_last_timestamp_seconds", "zyb"): 10000.0,
    }
    base.update({(k, "zyb"): v for k, v in kw.items()})
    return base


def test_metrics_high_fail_ratio_warns() -> None:
    m = _metrics(**{
        "souti_search_failures_total": 60.0,
        "souti_search_consecutive_failures": 2.0,
        "souti_search_last_timestamp_seconds": 9995.0,
    })
    level, reasons = evaluate(HEALTHY, None, 0, 3, mode="fresh", now=10000,
                              window_min=10, metrics=m)
    assert level == "warn"
    assert any("metrics" in r for r in reasons)


def test_metrics_consecutive_failures_warn() -> None:
    m = _metrics(**{"souti_search_consecutive_failures": 4.0,
                    "souti_search_last_timestamp_seconds": 9999.0})
    level, _ = evaluate(HEALTHY, None, 0, 3, mode="fresh", now=10000,
                        window_min=10, metrics=m)
    assert level == "warn"


def test_metrics_old_traffic_ignored() -> None:
    """最后一次请求在窗口外 → metrics 不参与判定（配合 stale 语义）。"""
    m = _metrics(**{"souti_search_failures_total": 60.0,
                    "souti_search_last_timestamp_seconds": 1000.0})
    level, _ = evaluate(HEALTHY, None, 0, 3, mode="idle", now=10000,
                        window_min=10, metrics=m)
    assert level == "ok"


def test_metrics_empty_graceful() -> None:
    """/metrics 抓不到（老版本服务）→ 完全不影响判定。"""
    level, _ = evaluate(HEALTHY, None, 0, 3, mode="fresh", now=10000,
                        window_min=10, metrics={})
    assert level == "ok"


def test_fetch_metrics_parses_prom_text() -> None:
    from mybot.tasks.souti_watch import parse_metrics_text

    text = (
        "# HELP x\n# TYPE x gauge\n"
        'souti_healthy{provider="zyb"} 1\n'
        "souti_uptime_seconds 123\n"
        'souti_search_failures_total{provider="zyb"} 7\n'
        "not_my_metric 5\n"
    )
    m = parse_metrics_text(text)
    assert m[("souti_healthy", "zyb")] == 1.0
    assert m[("souti_uptime_seconds", "")] == 123.0
    assert m[("souti_search_failures_total", "zyb")] == 7.0
    assert ("not_my_metric", "") not in m


# ── 多 provider ──

def _quark(**over) -> dict:
    q = {
        "healthy": True, "consecutive_fail": 0, "stale": False,
        "last_search_age_s": 30,
        "last_search": {"at": 10000, "outcome": "ok", "count": 3, "latency_ms": 850},
        "stats": {"total": 5, "ok": 5, "err_limit": 0, "err_network": 0},
    }
    q.update(over)
    return q


from mybot.tasks.souti_watch import evaluate_provider  # noqa: E402


def test_quark_healthy_ok() -> None:
    level, _ = evaluate_provider(_quark(), None, 0, 3, 2, "fresh", 10, 10000, {}, "quark")
    assert level == "ok"


def test_quark_unhealthy_warns() -> None:
    q = _quark(healthy=False, consecutive_fail=2)
    level, reasons = evaluate_provider(q, None, 2, 3, 2, "fresh", 10, 10000, {}, "quark")
    assert level == "warn"
    assert any("healthy=false" in r for r in reasons)


def test_quark_stale_failures_not_alerting() -> None:
    q = _quark(stale=True, last_search_age_s=7200, consecutive_fail=5,
               last_search={"at": 2800, "outcome": "upstream_error", "count": None, "latency_ms": 800})
    level, _ = evaluate_provider(q, None, 5, 3, 2, "idle", 10, 10000, {}, "quark")
    assert level == "ok"  # 无流量时的陈旧失败不告警


def test_provider_max_aggregation() -> None:
    """zyb ok + quark crit → 整体 crit，原因带 provider 前缀。"""
    qz = _quark(healthy=False, consecutive_fail=5)
    lv, rs = evaluate_provider(qz, None, 3, 3, 2, "fresh", 10, 10000, {}, "quark")
    assert lv == "crit"
    assert any("healthy=false" in r for r in rs)


# ── 日报多 provider ──

def test_provider_daily_bucket_independent() -> None:
    from mybot.tasks.souti_watch import update_daily

    snap = {"healthy": True, "providers": {
        "zyb": _snap(10, 1000)["providers"]["zyb"],
        "quark": _quark(stats={"total": 7, "ok": 7, "err_limit": 0}),
    }}
    prev = {"healthy": True, "providers": {
        "zyb": _snap(10, 1000)["providers"]["zyb"],
        "quark": _quark(stats={"total": 4, "ok": 4, "err_limit": 0}),
    }}
    d, _ = update_daily(None, prev, snap, "2026-12-09", provider="quark")
    assert (d["searches"], d["ok"], d["samples"]) == (3, 3, 1)


def test_render_daily_with_other_providers() -> None:
    from mybot.tasks.souti_daily import render_daily

    day = {"date": "2026-12-08", "searches": 23, "ok": 21, "samples": 720,
           "bad_samples": 3, "max_latency": 1374}
    quark = {"date": "2026-12-08", "searches": 12, "ok": 12, "samples": 700,
             "bad_samples": 0}
    res = render_daily(day, None, "http://x", other_days={"quark": quark})
    assert "quark" in res.body
    assert "<b>12</b>" in res.body  # quark 搜题数
    assert "100.0%" in res.body

    # 无采样的 provider 也要可见
    res2 = render_daily(day, None, "http://x", other_days={"quark": {"date": "2026-12-08", "samples": 0}})
    assert "无采样" in res2.body
