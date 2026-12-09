# mybot

单进程定时任务 → Telegram 推送。任务写在 `src/mybot/tasks/` 里，调度写在 `config.toml` 里。

## 快速开始

```bash
cp .env.example .env          # 填入 TG_BOT_TOKEN
# 编辑 config.toml：admin_ids、default_chat_id

uv sync
uv run mybot list             # 看已注册任务
uv run mybot run demo --dry   # 只打印不发送
uv run mybot run demo         # 真发一条
uv run mybot                  # 常驻：调度 + bot 命令（不带子命令）
```

## 加一个任务

```python
# src/mybot/tasks/my_task.py
from mybot.models import TaskResult
from mybot.registry import task

@task("my_task")
def my_task() -> TaskResult:          # async def 也支持
    return TaskResult(title="标题", body="<b>HTML</b> 正文")
```

```toml
[tasks.my_task]
cron      = "0 9 * * *"
enabled   = true
timeout   = 120
on_error  = "notify"   # 失败也推一条；silent 则只记日志
```

`body` 直接写 Telegram HTML（支持 `<b> <i> <code> <pre> <a>`）。
单条超 4096 字符自动分片，超过 3 片改发 `.md` 文件。

## Bot 命令

| 命令 | 说明 |
|---|---|
| `/list` | 任务列表 + 下次执行时间 |
| `/run <task> [dry]` | 立即执行（管理员） |
| `/status` | 调度器状态 + 最近失败（管理员） |
| `/last [task]` | 最近运行记录 |
| `/reload` | 重读 `config.toml`，不重启进程（管理员） |

## 说明

- 进程必须常驻，调度在进程内（APScheduler），不依赖 cron / launchd。
- 常驻方式（runpulse 托管，当前目录）：

  ```bash
  runpulse start /Users/pingfury/.local/bin/uv --name mybot --cwd $(pwd) -- run mybot
  runpulse logs mybot -f
  ```

  日常调试直接 `uv run mybot`。
- 运行记录存 `data/mybot.db`，日志在 `data/mybot.log`（5MB 滚动 3 份）。
- `max_concurrency` 改动需重启进程；其余配置 `/reload` 即可。
- 任务执行受 `timeout` 约束；推送在超时之外单独计时，推送失败只记 `notified=False`，不改写任务状态。
- 同步任务跑在线程池里，超时后线程无法强杀（Python 限制），但调度不会被阻塞。

## souti 巡检（`tasks/souti_watch.py`）

| 档位 | 含义 |
|---|---|
| `ok` | 健康，静默 |
| `warn` | 上游抖动/降级信号（`healthy=false` 连续 ≥2 次才推，单次抖动静默） |
| `crit` | 服务侧确定异常（连接被拒绝、`identity_invalid`、持续 unhealthy） |
| `unknown` | 本机网络不可达，**不冒充服务故障** |

新鲜度（对应服务端 stale 语义）：无流量时 `consecutive_fail`/`last_search.outcome`
是陈旧值，不作为告警依据——「没人用」与「真挂了」由此区分。
推送规则：只在档位变化或同档位超过 `cooldown_seconds`（2 小时）时推；
恢复消息只在「确实推送过告警」且异常持续 ≥ `min_bad_seconds` 时才推。

双信号源：主判定用 `/status`（健康聚合、身份、配额），增强判定用 `/metrics`
（Prometheus 文本）——最近窗口内有请求且失败率 >50% 或连败 ≥3 时补 warn，
即使 `/status` 的 last_search 尚未刷新也能先一步发现故障。metrics 抓不到时自动降级，不影响主流程。

多 provider（`providers = "zyb,quark"`）：每个 provider 独立跑健康/新鲜度/metrics 判定，
任一 crit 即整体 crit；消息里每个 provider 一行状态，日报里其他 provider 一行摘要。
注意 `/status` 顶层的 `healthy` 只聚合 zyb——quark 挂了它不会变 false，所以必须按块判定。

配额（`quota_exhausted`）是信息提示不是故障：进入时推一条「⏸️ 已用尽 · 预计 X 后恢复」，
期间不再推 warn/crit，解除时推「⏰ 配额已恢复」。

日报（`souti_daily`）：每天 `report_hour`（默认 9 点）后推昨日概况。
自门控设计——cron 每 10 分钟触发，内部按「该日期是否已确认送达」去重；
TG 瞬断、进程重启、错过整点都不会吞掉日报，最多迟到（标题会标「迟到」）。
