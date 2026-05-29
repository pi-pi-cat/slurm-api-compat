# slurm-api-compat

`slurm-api-compat` 是一个面向 JMS（Job Management Service）的 Slurm 兼容层。

它的目标不是重新实现一套作业管理系统，也不是完整复刻 Slurm OpenAPI，而是把 JMS 已经在用的提交、查询、取消能力接住，然后用可持久化、可限流、可恢复的方式去调用真实 Slurm 命令。

换句话说：JMS 仍然负责业务作业；`slurm-api-compat` 负责保护 Slurm。

## 为什么需要它

现有 JMS 直接调用 Slurm API。并发和作业规模上来后，会遇到几个典型问题：

- Slurm 控制器在高并发 submit/query 下变慢。
- 每个业务作业一被接受就进入 Slurm，`squeue` 中的 pending/running 数量迅速膨胀。
- 查询、取消和提交共享同一套 Slurm 后端压力，容易互相影响。
- JMS 重试如果没有额外保护，可能造成重复提交。

`slurm-api-compat` 在 JMS 和 Slurm 之间加了一层持久队列和命令适配器。API 先把请求写入数据库并返回虚拟作业 ID，后台 worker 再按配置的速率和并发窗口执行 `sbatch`、`scontrol`、`sacct`、`scancel`。

## 核心思路

提交接口返回的是 `compat_job_id`，它表示“这个作业已经被兼容层可靠接受”，但此时作业不一定已经进入 Slurm。

后台 submit worker 后续执行：

```text
sbatch --parsable
```

成功后再绑定：

```text
compat_job_id -> slurm_job_id
```

这样 JMS 可以先获得稳定 ID，Slurm 只看到当前真正被放行提交的作业数量，而不是全部业务 backlog。

## 当前能力

- `POST /jobs`：接受提交请求，写入持久化队列，返回 `compat_job_id`。
- `GET /jobs/{job_id}`：按 `compat_job_id` 或已绑定的 `slurm_job_id` 查询作业。
- `POST /jobs/{job_id}/cancel`：幂等取消作业，支持 queued/submitting/submitted 等状态。
- `POST /slurm/v0.0.39/job/submit`：Slurm REST 兼容提交接口，接受 `{script, job}`，返回 Slurm 风格 `job_id`。
- `GET /slurm/v0.0.39/job/{job_id}`：Slurm REST 兼容查询接口，按 compat 生成的虚拟整数 `job_id` 查询。
- `DELETE /slurm/v0.0.39/job/{job_id}`：Slurm REST 兼容取消接口，按 compat 生成的虚拟整数 `job_id` 取消。
- `GET /healthz`：健康检查。
- `GET /metrics`：导出简单文本指标。
- worker 进程：轮询待处理作业，执行受控 Slurm 命令。
- Alembic migration：管理数据库 schema。

目标 Slurm 版本：

- `21.08.8-2`
- `23.02.8`

不同 Slurm 版本的命令能力并不完全一致。例如 `scontrol --json` 在 `23.02.8` 中有文档支持，但 `21.08.8-2` 不一定可用，所以查询实现需要保留文本 fallback 路径。

## 运行方式

默认配置文件是：

```text
config/app.properities
```

日常使用只需要修改这个文件。没写或留空的字段会使用应用默认值：

```properties
database_url=postgresql+asyncpg://user:pass@host:5432/slurm_api_compat
auto_create_schema=false
submit_qps=2.0
worker_poll_interval_seconds=1.0
command_timeout_seconds=30.0
script_spool_dir=/tmp/slurm_scripts
```

生产环境应先执行迁移，再分别启动 API 和 worker：

```bash
slurm-api-compat-migrate
uvicorn main:app
slurm-api-compat-worker
```

本地 smoke test 可以把 `database_url` 改成 SQLite，并打开自动建表：

```properties
database_url=sqlite+aiosqlite:///./local.db
auto_create_schema=true
```

然后启动 API：

```bash
uvicorn main:app --reload
```

`auto_create_schema=true` 只适合本地验证。生产环境请保持关闭，让 schema 变更通过 Alembic migration 进入数据库。

worker 可以单次执行一轮，便于调试：

```bash
slurm-api-compat-worker --once
```

## 常用配置

优先修改 `config/app.properities`：

```text
database_url
auto_create_schema
submit_qps
worker_poll_interval_seconds
command_timeout_seconds
script_spool_dir
```

几个重要配置含义：

- `database_url`：数据库连接，API、worker、migration 都会使用。
- `submit_qps`：后台实际提交到 Slurm 的速率上限；留空表示不做本地延迟。
- `command_timeout_seconds`：单次 Slurm 命令超时时间。
- `script_spool_dir`：worker 写临时 sbatch 脚本的目录；留空时使用系统临时目录。
- `worker_poll_interval_seconds`：worker 空转轮询间隔。

部署平台如果更适合用环境变量，也可以设置 `SLURM_COMPAT_` 前缀变量覆盖文件值，例如 `SLURM_COMPAT_DATABASE_URL`、`SLURM_COMPAT_SUBMIT_QPS`。普通未加前缀的环境变量会被忽略。

## API 示例

JMS 推荐使用 Slurm REST 兼容接口。请求和响应尽量保持 Slurm `v0.0.39` 形状，JMS 只需要把 Slurm API 的 base URL 换到 compat。

提交作业：

```bash
curl -X POST http://127.0.0.1:8000/slurm/v0.0.39/job/submit \
  -H 'content-type: application/json' \
  -d '{
    "script": "#!/bin/bash\necho hello\n",
    "job": {
      "name": "demo",
      "partition": "debug",
      "standard_output": "/tmp/job-%j.out",
      "standard_error": "/tmp/job-%j.err"
    }
  }'
```

典型响应：

```json
{
  "meta": {
    "plugin": {
      "type": "openapi/v0.0.39",
      "name": "Slurm OpenAPI v0.0.39",
      "data_parser": "v0.0.39"
    },
    "Slurm": {
      "version": {
        "major": 23,
        "minor": 2,
        "micro": 8
      },
      "release": "23.02.8"
    }
  },
  "errors": [],
  "warnings": [],
  "result": {
    "job_id": 1000001,
    "step_id": "batch",
    "error_code": 0,
    "error": "No error",
    "job_submit_user_msg": ""
  },
  "job_id": 1000001,
  "step_id": "batch",
  "job_submit_user_msg": ""
}
```

这里的 `job_id` 是 compat 生成的虚拟整数 ID，不是真实 Slurm job ID。后台 worker 真正 `sbatch` 成功后，compat 会在内部维护虚拟 `job_id` 到真实 `slurm_job_id` 的绑定。

查询：

```bash
curl http://127.0.0.1:8000/slurm/v0.0.39/job/1000001
```

取消：

```bash
curl -X DELETE http://127.0.0.1:8000/slurm/v0.0.39/job/1000001
```

内部调试接口仍然保留：

```bash
curl -X POST http://127.0.0.1:8000/jobs \
  -H 'content-type: application/json' \
  -d '{
    "jms_job_id": "job_123",
    "idempotency_key": "job_123-submit-v1",
    "script": "#!/bin/bash\necho hello\n",
    "sbatch_options": {
      "job_name": "demo",
      "partition": "cpu"
    }
  }'
```

典型响应：

```json
{
  "compat_job_id": "cjob_...",
  "slurm_job_id": null,
  "state": "SUBMIT_QUEUED",
  "accepted": true,
  "idempotent_replay": false
}
```

### Slurm 回调 ID 约定

compat 实际提交到 Slurm 时会把虚拟 ID 写入 job comment：

```text
--comment=compat:<compat_job_id>
```

Prolog/Epilog 回调脚本应优先从 `SLURM_JOB_COMMENT` 解析 `compat_job_id`，并继续把它作为 JMS 原有回调字段里的 `job_id` 发送。这样 JMS 的 Redis 缓存键保持为提交响应里的 `compat_job_id`，不需要 JMS 额外理解 Slurm 的数字 ID。

脚本解析示例：

```bash
comment="${SLURM_JOB_COMMENT:-}"
case "$comment" in
  compat:*) job_id="${comment#compat:}" ;;
  *) job_id="${SLURM_JOB_ID:-$SLURM_JOBID}" ;;
esac
```

compat 自己仍然持久维护 `compat_job_id -> slurm_job_id` 映射。查询 `/jobs/{compat_job_id}` 时，compat 会使用内部映射找到真实 `slurm_job_id`，再按受控策略查询 Slurm 或返回本地状态。

## 状态模型

常见状态包括：

```text
SUBMIT_QUEUED
SUBMITTING
SUBMITTED
CANCEL_REQUESTED
CANCELLED
FAILED_TO_SUBMIT
SUBMIT_UNKNOWN
COMPLETED
FAILED
```

关键语义：

- `SUBMIT_QUEUED`：请求已持久化，但还没有实际提交到 Slurm。
- `SUBMITTING`：worker 正在执行提交。
- `SUBMITTED`：已经绑定真实 `slurm_job_id`。
- `CANCELLED`：本地取消完成，queued 作业不会再进入 Slurm。
- `SUBMIT_UNKNOWN`：`sbatch` 超时或结果不确定，需要后续 reconcile。

## 代码结构

当前源码采用扁平 `src` 布局，入口文件直接放在 `src/main.py`：

```text
src/
  main.py              # FastAPI ASGI 入口
  worker_main.py       # worker CLI 入口
  migrate_main.py      # migration CLI 入口
  app/                 # API、schemas、service、repository、DB 配置
  domain/              # 领域状态和状态转换
  runtime/             # worker runtime 组装
  slurm/               # Slurm 命令适配器
  workers/             # submit/cancel 后台 worker
```

测试按领域分层放在：

```text
tests/app/
tests/domain/
tests/runtime/
tests/slurm/
tests/workers/
tests/integration/
```

## 全部文件作用

下面只列项目文件，不展开 `.git/`、`.venv/`、`.pytest_cache/`、`dist/`、`__pycache__/` 这类本地生成目录。

### 根目录与配置

| 文件 | 作用 |
|---|---|
| `.gitignore` | Git 忽略规则，排除虚拟环境、缓存、构建产物等本地文件。 |
| `AGENTS.md` | 本仓库给 Codex/AI agent 的编码约束，强调小步、类型安全、不要过度抽象。 |
| `README.md` | 项目主说明，覆盖背景、运行方式、API、状态模型、文件作用和验证方式。 |
| `alembic.ini` | Alembic 命令配置，指向 migration 环境和日志格式。 |
| `config/app.properities` | 本地/部署运行配置文件，包含数据库、worker 轮询、命令超时、脚本目录等配置。 |
| `pyproject.toml` | Python 包元数据、依赖、console script、构建配置和 pytest 配置。 |
| `uv.lock` | `uv` 依赖锁文件，固定当前依赖解析结果。 |

### 设计与计划文档

| 文件 | 作用 |
|---|---|
| `docs/slurm-api-compat/01-context-and-requirements.md` | 背景和需求文档，说明为什么要在 JMS 和 Slurm 之间加兼容层。 |
| `docs/slurm-api-compat/02-architecture-blueprint.md` | 架构蓝图，描述 API、数据库、worker、Slurm 命令适配之间的关系。 |
| `docs/slurm-api-compat/03-api-contract.md` | API 契约，记录提交、查询、取消、绑定查询等接口语义。 |
| `docs/slurm-api-compat/04-state-machine-and-reliability.md` | 状态机和可靠性说明，覆盖提交、取消、未知状态、重试和恢复策略。 |
| `docs/slurm-api-compat/05-slurm-command-strategy.md` | Slurm 命令策略，说明 `sbatch`、`scontrol`、`sacct`、`scancel` 的调用和 fallback。 |
| `docs/slurm-api-compat/06-implementation-plan.md` | 初始实现计划，把架构拆成可执行的开发步骤。 |
| `docs/slurm-api-compat/07-ai-implementation-prompt.md` | 面向 AI 实现的提示词，保留当时的交接上下文。 |
| `docs/slurm-api-compat/interface-strategy.html` | 接口策略的 HTML 版本，便于直接在浏览器里查看。 |
| `docs/superpowers/plans/2026-05-27-pythonic-refactor.md` | Pythonic 重构执行计划，描述分层、状态、仓储、worker 的重构步骤。 |
| `docs/superpowers/specs/2026-05-27-pythonic-refactor-design.md` | Pythonic 重构设计说明，定义重构目标和边界。 |

### 数据库迁移

| 文件 | 作用 |
|---|---|
| `migrations/env.py` | Alembic 运行环境，读取 `SLURM_COMPAT_`/配置文件里的数据库地址并执行异步迁移。 |
| `migrations/versions/20260526_0001_create_jobs.py` | 初始 migration，创建 `jobs` 表、唯一约束和查询索引。 |
| `migrations/versions/20260529_0002_add_slurm_rest_job_id.py` | 为 Slurm REST 兼容接口增加虚拟整数 job ID 列和唯一索引。 |

### 应用源码

| 文件 | 作用 |
|---|---|
| `src/main.py` | ASGI 入口，按运行配置创建 FastAPI `app`。 |
| `src/worker_main.py` | worker CLI 入口，支持常驻运行和 `--once` 单轮调试。 |
| `src/migrate_main.py` | migration CLI 入口，执行 Alembic `upgrade head`。 |
| `src/metrics.py` | 简单内存指标注册表，供 worker 计数并由 `/metrics` 暴露。 |
| `src/query_fallback.py` | 查询 fallback 服务，先查 `scontrol`，未找到再查 `sacct`，并提供限流、缓存、singleflight。 |
| `src/reconciler.py` | 后台修复器，把长时间卡在提交中的作业标成未知，并重试取消请求。 |
| `src/app/__init__.py` | `app` 包标记文件。 |
| `src/app/main.py` | FastAPI 应用工厂和 lifespan，负责按配置初始化 repository、schema、metrics。 |
| `src/app/deps.py` | FastAPI dependency 获取函数，从 `app.state` 取 repository、query service、metrics。 |
| `src/app/core/__init__.py` | `app.core` 包导出入口。 |
| `src/app/core/config.py` | 应用配置定义和加载逻辑，合并 `config/app.properities` 与 `SLURM_COMPAT_` 环境变量。 |
| `src/app/core/database.py` | SQLAlchemy asyncio engine、sessionmaker、schema 初始化和 repository 工厂。 |
| `src/app/core/exceptions.py` | 项目基础异常类型。 |
| `src/app/core/responses.py` | 统一错误响应构造函数。 |
| `src/app/models/__init__.py` | ORM model 包导出入口。 |
| `src/app/models/job.py` | `jobs` 表 ORM 模型，定义作业 ID、状态、payload、时间戳和索引。 |
| `src/app/repositories/__init__.py` | repository 包导出入口。 |
| `src/app/repositories/job_records.py` | `JobCreate` 数据类，表达创建作业所需字段。 |
| `src/app/repositories/job_queries.py` | SQL 查询构造函数，集中定义按 Slurm ID、幂等键、队列状态、取消状态等查询。 |
| `src/app/repositories/job_mutations.py` | ORM 行状态变更函数，集中处理 claim、绑定 Slurm ID、状态更新和取消迁移。 |
| `src/app/repositories/job_repo.py` | `JobRepository`，封装所有数据库读写和事务边界。 |
| `src/app/routers/__init__.py` | 导出 FastAPI job router 和 Slurm REST 兼容 router。 |
| `src/app/routers/job.py` | HTTP 路由层，暴露健康检查、指标、提交、查询、取消、Slurm 绑定查询。 |
| `src/app/routers/slurm_rest.py` | Slurm REST `v0.0.39` 兼容路由，暴露 submit/query/cancel 子集。 |
| `src/app/schemas/__init__.py` | API schema 包导出入口。 |
| `src/app/schemas/job.py` | Pydantic 请求/响应模型，定义提交、查询、取消、绑定查询的数据形状。 |
| `src/app/schemas/slurm_rest.py` | Slurm REST 兼容响应构造和本地作业状态映射。 |
| `src/app/schemas/slurm_rest_mapping.py` | 把 Slurm REST submit body 映射成现有 worker 可消费的 payload。 |
| `src/app/services/__init__.py` | service 包导出入口。 |
| `src/app/services/job_service.py` | 作业应用服务，组合 repository 并把 ORM 结果转换为 API response。 |
| `src/app/services/slurm_rest_service.py` | Slurm REST 提交应用服务，分配虚拟 job ID 并创建本地队列作业。 |
| `src/domain/__init__.py` | domain 包导出入口。 |
| `src/domain/states.py` | 作业状态枚举和取消状态转换规则。 |
| `src/runtime/__init__.py` | runtime 包导出入口。 |
| `src/runtime/worker.py` | worker runtime 组装层，把配置、repository、真实 Slurm adapter、worker 组合起来。 |
| `src/slurm/__init__.py` | Slurm 适配层的统一导出入口。 |
| `src/slurm/commands.py` | Slurm 命令名枚举，避免散落魔法字符串。 |
| `src/slurm/command_runner.py` | `asyncio.create_subprocess_exec` 包装，执行外部命令并返回结构化结果。 |
| `src/slurm/capabilities.py` | Slurm 能力探测，检查命令版本、`sbatch --parsable`、`scontrol --json`、`sacct` 字段支持。 |
| `src/slurm/sbatch.py` | `sbatch` 适配器，构建 allowlist 参数、解析 `--parsable` 输出、处理超时和 stdin fallback。 |
| `src/slurm/query.py` | `scontrol`/`sacct` 查询适配器和文本输出解析函数。 |
| `src/slurm/scancel.py` | `scancel` 适配器，把取消命令结果映射成类型化状态。 |
| `src/workers/__init__.py` | worker 包导出入口。 |
| `src/workers/submit.py` | 提交 worker，领取本地队列作业、写临时脚本、按 QPS 调用 `sbatch` 并记录结果。 |
| `src/workers/cancel.py` | 取消 worker，查找 `CANCEL_REQUESTED` 作业并调用 `scancel`。 |

### 测试代码

| 文件 | 作用 |
|---|---|
| `tests/__init__.py` | tests 包标记文件。 |
| `tests/conftest.py` | pytest 全局配置入口，目前保持空文件用于包结构。 |
| `tests/app/core/test_runtime_app.py` | 测试配置加载、配置文件优先级、应用启动时 repository/schema 初始化。 |
| `tests/app/repositories/test_repository.py` | 测试 repository 的幂等创建、查询、claim、取消和状态枚举加载。 |
| `tests/app/routers/test_cancel_api.py` | 测试取消 API 对 queued、submitted、terminal、missing 作业的行为。 |
| `tests/app/routers/test_health.py` | 测试 `/healthz` 健康检查。 |
| `tests/app/routers/test_query_api.py` | 测试查询 API、Slurm ID 反查、绑定查询和 fallback 失败时的本地 stale 响应。 |
| `tests/app/routers/test_slurm_rest_api.py` | 测试 Slurm REST 兼容 submit/query/cancel 响应和虚拟 job ID 行为。 |
| `tests/app/routers/test_submit_api.py` | 测试提交 API 的持久化、幂等重放、唯一约束冲突和不直接调用 Slurm。 |
| `tests/docs/test_readme_runtime_docs.py` | 测试 README 是否记录运行命令、回调 comment 契约和当前文件作用。 |
| `tests/domain/test_states.py` | 测试取消状态转换纯函数。 |
| `tests/integration/test_load_failure_scenarios.py` | 集成式测试高并发提交限速、重复提交、worker 重启后的可恢复性。 |
| `tests/migrations/test_migrations.py` | 测试 Alembic 配置、初始 migration 内容和 migration CLI。 |
| `tests/project/test_package_structure.py` | 结构守护测试，限制包分层、函数长度、文件长度和禁止旧路径回流。 |
| `tests/project/test_project_metadata.py` | 测试项目元数据和 console script 声明。 |
| `tests/runtime/test_worker_main.py` | 测试 worker CLI 对 `--once` 和常驻模式的分支。 |
| `tests/runtime/test_worker_runtime.py` | 测试 worker runtime 组装、单轮处理、停止循环和 schema 策略。 |
| `tests/slurm/test_capability_probe.py` | 测试 Slurm 能力探测对版本、命令能力、worker readiness 的判断。 |
| `tests/slurm/test_command_runner.py` | 测试命令执行器的 argv 安全、stdin、超时和命令不存在结果。 |
| `tests/slurm/test_query_adapters.py` | 测试 `scontrol -o`、`sacct -P` 的解析和查询适配行为。 |
| `tests/slurm/test_query_fallback.py` | 测试查询 fallback 的 singleflight、TTL 缓存和并发限流。 |
| `tests/slurm/test_sbatch_adapter.py` | 测试 `sbatch` 参数构建、comment 约定、stdout 解析、失败、超时和 stdin fallback。 |
| `tests/support/__init__.py` | 测试支持包标记文件。 |
| `tests/support/fakes.py` | worker 测试用 fake Slurm adapter、fake clock 等测试替身。 |
| `tests/support/job_fixtures.py` | pytest fixture，提供内存 SQLite repository、作业构造器和时间调整工具。 |
| `tests/support/structure.py` | 项目结构测试的 AST/导入分析辅助函数。 |
| `tests/workers/test_cancel_worker.py` | 测试取消 worker 的 `scancel` 调用、queued 取消阻断提交、提交取消竞态。 |
| `tests/workers/test_metrics.py` | 测试指标文本输出和提交 worker 指标计数。 |
| `tests/workers/test_reconciler.py` | 测试 reconciler 对 stale submitting 和 cancel retry 的处理。 |
| `tests/workers/test_submit_worker_failures.py` | 测试提交 worker 在确定失败和 adapter 异常时标记失败。 |
| `tests/workers/test_submit_worker_rate_limit.py` | 测试提交 worker 遵守 `submit_qps` 限速。 |
| `tests/workers/test_submit_worker_spool.py` | 测试临时脚本写入、清理和写脚本失败时的状态。 |
| `tests/workers/test_submit_worker_success.py` | 测试提交 worker 成功绑定 Slurm ID，以及超时标记未知。 |

## 开发与验证

安装依赖并运行测试：

```bash
uv run pytest
```

构建包：

```bash
uv build
```

使用你本机的真实 Slurm 命令做 smoke test 前，先把 slurm-docker 的命令目录放进 `PATH`：

```bash
export PATH="/Users/yxf/Downloads/slurm/files/slurm-docker/bin:$PATH"
sinfo
scontrol --version
sbatch --help | rg -- --parsable
sacct --helpformat
```

这些命令用于确认当前 shell 能找到真实的 `sinfo`、`scontrol`、`sbatch`、`sacct`。API/worker 的自动化测试仍然优先使用 fake adapter，避免单元测试依赖集群状态；真实命令适合用于本地集成 smoke test。

### 已覆盖测试场景

取消与提交相关的关键情况已经用自动化测试覆盖：

| 场景 | 期望 | 测试位置 |
|---|---|---|
| queued 作业被取消 | 状态变为 `CANCELLED`，且不会再执行 `sbatch` | `tests/app/routers/test_cancel_api.py`、`tests/workers/test_cancel_worker.py` |
| submitting 作业被取消 | 状态暂留 `SUBMITTING`，记录 `cancel_requested=True`，等待绑定后取消 | `tests/app/routers/test_cancel_api.py` |
| submitting 作业重复取消 | 第二次取消不改状态，只保持 `cancel_requested=True` | `tests/app/routers/test_cancel_api.py`、`tests/domain/test_states.py` |
| submitted 作业被取消 | 状态变为 `CANCEL_REQUESTED`，由 cancel worker 调用 `scancel` | `tests/app/routers/test_cancel_api.py`、`tests/workers/test_cancel_worker.py` |
| submitted 作业用 Slurm ID 取消 | 能反查 compat 作业并进入 `CANCEL_REQUESTED` | `tests/app/routers/test_cancel_api.py` |
| `CANCEL_REQUESTED` 重复取消 | 幂等返回当前状态，不重复改变状态 | `tests/app/routers/test_cancel_api.py`、`tests/domain/test_states.py` |
| `CANCELLED` 重复取消 | 幂等返回 `CANCELLED` | `tests/app/routers/test_cancel_api.py` |
| `FAILED_TO_SUBMIT` 被取消 | terminal 状态保持不变 | `tests/app/routers/test_cancel_api.py`、`tests/domain/test_states.py` |
| `SUBMIT_UNKNOWN` 被取消 | terminal/人工介入状态保持不变 | `tests/app/routers/test_cancel_api.py`、`tests/domain/test_states.py` |
| submit/cancel 竞态 | `sbatch` 成功绑定后直接进入 `CANCEL_REQUESTED` | `tests/workers/test_cancel_worker.py` |
| `scancel` 成功 | 本地状态变为 `CANCELLED`，下一轮不再重复取消 | `tests/workers/test_cancel_worker.py` |
| `scancel` 失败 | 保持 `CANCEL_REQUESTED` 并记录错误，后续可重试 | `tests/workers/test_cancel_worker.py` |
| `sbatch` 成功 | 绑定真实 `slurm_job_id`，状态变为 `SUBMITTED` | `tests/workers/test_submit_worker_success.py` |
| `sbatch` 超时 | 状态变为 `SUBMIT_UNKNOWN`，不会自动重复提交 | `tests/workers/test_submit_worker_success.py` |
| `sbatch` 确定失败或 adapter 异常 | 状态变为 `FAILED_TO_SUBMIT` 并记录错误 | `tests/workers/test_submit_worker_failures.py` |
| worker 重启后 stale submitting | reconciler 转为 `SUBMIT_UNKNOWN` | `tests/workers/test_reconciler.py` |
| 重复提交相同幂等键 | 返回同一个 `compat_job_id`，不创建第二行 | `tests/app/routers/test_submit_api.py`、`tests/integration/test_load_failure_scenarios.py` |

项目约束：

- Python 3.11+
- FastAPI
- SQLAlchemy asyncio
- Alembic
- asyncio subprocess
- pytest / pytest-asyncio

实现原则是小而清楚：优先纯函数，副作用显式；重复出现的状态和命令名用枚举或常量；DB 模型使用 SQLAlchemy 2.x `Mapped` 风格；不要为了“未来可能需要”提前抽象。

## 设计文档

更完整的背景、接口和实现计划在 `docs/slurm-api-compat/` 中。建议按这个顺序阅读：

1. [背景与需求](docs/slurm-api-compat/01-context-and-requirements.md)
2. [架构蓝图](docs/slurm-api-compat/02-architecture-blueprint.md)
3. [API 契约](docs/slurm-api-compat/03-api-contract.md)
4. [状态机与可靠性](docs/slurm-api-compat/04-state-machine-and-reliability.md)
5. [Slurm 命令策略](docs/slurm-api-compat/05-slurm-command-strategy.md)
6. [实现计划](docs/slurm-api-compat/06-implementation-plan.md)
7. [AI 实现提示词](docs/slurm-api-compat/07-ai-implementation-prompt.md)

## 边界说明

`slurm-api-compat` 不负责：

- 业务作业状态展示。
- 用户鉴权和业务权限。
- 替代 JMS 的 Redis 查询缓存。
- 自动调优 Slurm 集群。
- 实现完整 Slurm API。

这些仍然应该留在 JMS 或 Slurm 自身的职责边界内。
