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
uv run mybot daemon           # 常驻：调度 + bot 命令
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
- 运行记录存 `data/mybot.db`，日志在 `data/mybot.log`（5MB 滚动 3 份）。
- `max_concurrency` 改动需重启进程；其余配置 `/reload` 即可。
- 同步任务跑在线程池里，超时后线程无法强杀（Python 限制），但调度不会被阻塞。
