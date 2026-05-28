# slurm-api-compat 重构规范 · Pythonic Edition

你正在重构 `slurm-api-compat`，一个 FastAPI + SQLAlchemy(asyncio) + asyncio subprocess 的 Python 3.11 服务。
目标：**代码最小化、结构清晰、类型安全、可读性第一**。不允许为了"灵活性"提前抽象。

---

## 规则 1：用数据类表达领域概念，不用裸字典

### 禁止
```python
# 到处传 dict，没人知道里面有什么
result = {"slurm_job_id": "123", "timed_out": False, "stderr": "..."}
job_data = {"state": "SUBMIT_QUEUED", "compat_job_id": cjid}
```

### 要求：有意义的 dataclass / NamedTuple 表达返回值
```python
from dataclasses import dataclass

@dataclass(frozen=True, slots=True)
class CommandResult:
    stdout: str
    stderr: str
    returncode: int | None
    timed_out: bool = False

    @property
    def succeeded(self) -> bool:
        return not self.timed_out and self.returncode == 0
```

**判断标准**：如果一个函数返回超过两个相关值，就用 dataclass，不用 tuple 也不用 dict。

---

## 规则 2：用 StrEnum 代替魔法字符串

### 禁止
```python
job.state = "SUBMIT_QUEUED"      # 打错了不会报错
if job.state == "SUBMITING":     # 手滑了，找半天
    ...
```

### 要求
```python
import enum

class JobState(str, enum.Enum):
    SUBMIT_QUEUED    = "SUBMIT_QUEUED"
    SUBMITTING       = "SUBMITTING"
    SUBMITTED        = "SUBMITTED"
    CANCEL_REQUESTED = "CANCEL_REQUESTED"
    CANCELLED        = "CANCELLED"
    FAILED_TO_SUBMIT = "FAILED_TO_SUBMIT"
    SUBMIT_UNKNOWN   = "SUBMIT_UNKNOWN"

    @property
    def is_terminal(self) -> bool:
        return self in {
            self.SUBMITTED, self.CANCELLED,
            self.FAILED_TO_SUBMIT, self.SUBMIT_UNKNOWN,
        }
```

所有 Slurm 命令名、配置 key 等重复出现超过两次的字符串，都用 Enum 或常量。

---

## 规则 3：函数只做一件事，不超过 20 行

### 禁止
```python
async def submit_worker_loop(session, config):
    while True:
        # 查询待提交的 jobs
        jobs = await session.execute(...)
        for job in jobs:
            # 修改状态
            job.state = "SUBMITTING"
            await session.commit()
            # 构建命令
            argv = ["sbatch", "--parsable"]
            if config.use_comment:
                argv += ["--comment", job.compat_job_id]
            # 执行命令
            proc = await asyncio.create_subprocess_exec(...)
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=30)
            # 解析结果
            slurm_id = stdout.strip().split(";")[0]
            # 更新状态
            job.slurm_job_id = slurm_id
            job.state = "SUBMITTED"
            await session.commit()
        await asyncio.sleep(config.poll_interval)
```

### 要求：每个函数只做一件事
```python
# 各自独立，各自可测
async def claim_queued_jobs(session: AsyncSession, batch: int) -> list[Job]: ...
async def run_command(argv: list[str], timeout: float) -> CommandResult: ...
def parse_sbatch_output(stdout: str) -> str: ...          # 纯函数，最好测
async def bind_slurm_job(session: AsyncSession, job: Job, slurm_id: str) -> None: ...

# worker loop 只是组合
async def _process_one(session, job, cfg):
    result = await run_command(build_sbatch_argv(job, cfg), cfg.command_timeout)
    if result.timed_out:
        await transition(session, job, JobState.SUBMIT_UNKNOWN)
    elif result.succeeded:
        slurm_id = parse_sbatch_output(result.stdout)
        await bind_slurm_job(session, job, slurm_id)
    else:
        await transition(session, job, JobState.FAILED_TO_SUBMIT)
```

---

## 规则 4：纯函数优先，副作用显式标注

凡是不依赖 DB / 外部系统 / 时间 的逻辑，写成普通 `def`（不是 `async def`），方便测试。

```python
# 好：纯函数，一行测试
def build_sbatch_argv(
    script_path: str,
    compat_job_id: str,
    *,
    use_comment: bool,
    extra_opts: dict[str, str],
) -> list[str]:
    argv = ["sbatch", "--parsable"]
    if use_comment:
        argv.extend(["--comment", compat_job_id])
    for k, v in extra_opts.items():
        argv.extend([f"--{k}", v])
    argv.append(script_path)
    return argv

# 好：纯函数，单元测试不需要任何 mock
def parse_sbatch_stdout(stdout: str) -> str | None:
    token = stdout.strip().split(";")[0].strip()
    return token if token.isdigit() else None
```

副作用函数（写DB、执行命令）用 `async def`，并且函数名里体现副作用：
`create_job`、`bind_slurm_id`、`run_command` — 不是 `process`、`handle`、`do_thing`。

---

## 规则 5：用 `match/case` 处理状态分支，不用 if-elif 链

### 禁止
```python
if job.state == "SUBMIT_QUEUED":
    job.state = "CANCELLED"
elif job.state == "SUBMITTING":
    job.cancel_requested = True
elif job.state == "SUBMITTED":
    job.state = "CANCEL_REQUESTED"
elif job.state in ("COMPLETED", "FAILED", "CANCELLED", "FAILED_TO_SUBMIT"):
    return  # already terminal
else:
    raise ValueError(f"unknown state {job.state}")
```

### 要求
```python
def apply_cancel(job: Job) -> Job:
    match job.state:
        case JobState.SUBMIT_QUEUED:
            return replace(job, state=JobState.CANCELLED)
        case JobState.SUBMITTING:
            return replace(job, cancel_requested=True)
        case JobState.SUBMITTED:
            return replace(job, state=JobState.CANCEL_REQUESTED)
        case _ if job.state.is_terminal:
            return job   # idempotent
        case _:
            raise InvalidStateTransition(job.state, "cancel")
```

---

## 规则 6：配置用 pydantic BaseSettings，一处定义

```python
# config.py
from pydantic_settings import BaseSettings
from pydantic import Field

class Settings(BaseSettings):
    database_url: str
    submit_qps: float = Field(default=2.0, gt=0)
    max_submit_concurrency: int = Field(default=4, ge=1)
    max_scontrol_concurrency: int = Field(default=8, ge=1)
    max_sacct_concurrency: int = Field(default=4, ge=1)
    max_scancel_concurrency: int = Field(default=8, ge=1)
    command_timeout_seconds: float = Field(default=30.0, gt=0)
    worker_poll_interval_seconds: float = Field(default=1.0, gt=0)
    script_spool_dir: str = "/tmp/slurm_scripts"
    submit_unknown_after_seconds: float = Field(default=120.0, gt=0)

    model_config = {"env_prefix": "SLURM_COMPAT_", "case_sensitive": False}

# 单例，模块级别
_settings: Settings | None = None

def get_settings() -> Settings:
    global _settings
    if _settings is None:
        _settings = Settings()
    return _settings
```

**任何地方要用配置，只调 `get_settings()`，不要把 config 对象到处传参。**

---

## 规则 7：SQLAlchemy 用 `Mapped` 类型标注，不用老式 Column

### 禁止（旧式写法）
```python
class Job(Base):
    __tablename__ = "jobs"
    compat_job_id = Column(String, primary_key=True)
    state = Column(String, nullable=False)
    created_at = Column(DateTime, nullable=False)
```

### 要求（SQLAlchemy 2.x Mapped 风格）
```python
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy import String, Boolean, DateTime, JSON
from datetime import datetime

class Base(DeclarativeBase):
    pass

class Job(Base):
    __tablename__ = "jobs"

    compat_job_id:   Mapped[str]           = mapped_column(String, primary_key=True)
    idempotency_key: Mapped[str]           = mapped_column(String, unique=True, nullable=False)
    state:           Mapped[str]           = mapped_column(String, nullable=False)
    cancel_requested:Mapped[bool]          = mapped_column(Boolean, default=False, nullable=False)
    slurm_job_id:    Mapped[str | None]    = mapped_column(String, nullable=True)
    submit_payload:  Mapped[dict]          = mapped_column(JSON, nullable=False)
    submit_attempts: Mapped[int]           = mapped_column(default=0, nullable=False)
    last_error:      Mapped[str | None]    = mapped_column(String, nullable=True)
    created_at:      Mapped[datetime]      = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at:      Mapped[datetime]      = mapped_column(DateTime(timezone=True), nullable=False)
```

好处：IDE 自动补全 `job.state`，类型检查能发现 `job.staet` 这类手误。

---

## 规则 8：异步上下文管理器管理资源，不用手动 try/finally

### 禁止
```python
script_path = write_script(job)
try:
    result = await run_command(...)
    ...
finally:
    os.unlink(script_path)
```

### 要求
```python
from contextlib import asynccontextmanager

@asynccontextmanager
async def script_spool(job: Job, spool_dir: str):
    path = _write_script(job, spool_dir)
    try:
        yield path
    finally:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(path)

# 使用方
async with script_spool(job, cfg.script_spool_dir) as script_path:
    result = await run_command(build_sbatch_argv(script_path, ...), ...)
```

---

## 规则 9：日志用 `%s` 懒求值，携带结构化字段

### 禁止
```python
print(f"Submitting job {job.compat_job_id}")       # 用 print
logger.info(f"sbatch failed: {e}")                 # f-string 在日志里性能差
logger.info("job %s failed, error: %s, state: %s, attempts: %s" % (...))  # 太多位置参数
```

### 要求
```python
import logging
logger = logging.getLogger(__name__)

# 懒求值，日志级别不够时不格式化
logger.info("sbatch succeeded cjid=%s slurm_id=%s", job.compat_job_id, slurm_id)
logger.warning("sbatch timed out cjid=%s attempt=%d", job.compat_job_id, job.submit_attempts)
logger.error("sbatch failed cjid=%s rc=%d stderr=%s",
             job.compat_job_id, result.returncode, result.stderr[:200])
```

绑定公共字段用 `LoggerAdapter`：
```python
def job_logger(job: Job) -> logging.LoggerAdapter:
    return logging.LoggerAdapter(logger, {
        "compat_job_id": job.compat_job_id,
        "slurm_job_id":  job.slurm_job_id,
    })
```

---

## 规则 10：测试用 fixture 组合，不用继承

### 禁止
```python
class TestSubmitBase:
    def setup_method(self): ...

class TestSubmitSuccess(TestSubmitBase):
    def test_xxx(self): ...

class TestSubmitFailure(TestSubmitBase):
    def test_yyy(self): ...
```

### 要求：pytest fixture 组合
```python
# conftest.py
import pytest_asyncio
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession

@pytest_asyncio.fixture
async def session():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    async with AsyncSession(engine) as s:
        yield s

@pytest_asyncio.fixture
async def queued_job(session):
    job = make_job(state=JobState.SUBMIT_QUEUED)
    session.add(job)
    await session.commit()
    return job

# test_submit.py
async def test_sbatch_success_binds_slurm_id(session, queued_job):
    fake_result = CommandResult(stdout="12345\n", stderr="", returncode=0)
    await handle_submit_result(session, queued_job, fake_result)
    await session.refresh(queued_job)
    assert queued_job.slurm_job_id == "12345"
    assert queued_job.state == JobState.SUBMITTED
```

**parse 函数单独测，无需 DB fixture：**
```python
@pytest.mark.parametrize("stdout,expected", [
    ("12345\n",          "12345"),
    ("12345;cluster\n",  "12345"),
    ("",                 None),
    ("not-a-number",     None),
])
def test_parse_sbatch_stdout(stdout, expected):
    assert parse_sbatch_stdout(stdout) == expected
```

---

## 规则 11：类型标注的正确姿势（Python 3.11+）

```python
# 用 X | None，不用 Optional[X]
def get_job(job_id: str) -> Job | None: ...

# 用 list[str]，不用 List[str]
def build_argv(opts: dict[str, str]) -> list[str]: ...

# 用 TypeAlias 给复杂类型命名
type JobId = str
type SlurmJobId = str

# 用 Protocol 代替 ABC（大多数场景）
from typing import Protocol

class CommandRunner(Protocol):
    async def run(self, argv: list[str], timeout: float) -> CommandResult: ...
```

---

## 规则 12：文件大小与职责边界

| 文件最大行数 | 信号 |
|---|---|
| > 300 行 | 必须拆分 |
| > 150 行 | 考虑拆分 |
| < 50 行  | 正常 |

每个文件对应一个清晰的问题域：

| 文件 | 只做这一件事 |
|---|---|
| `config.py` | 读取和验证环境变量 |
| `models.py` | 定义数据库表结构 |
| `schemas.py` | 定义 API 请求/响应格式 |
| `db.py` | engine、session 工厂 |
| `repo.py` | 所有 SQL 操作 |
| `executor.py` | `asyncio.create_subprocess_exec` 包装 |
| `sbatch.py` | sbatch argv 构建 + stdout 解析 |
| `worker.py` | worker 主循环（组合 repo + executor） |
| `api.py` | FastAPI router（组合 repo + schemas） |

---

## 通用禁止清单

| 反模式 | 原因 |
|---|---|
| `Dict`, `List`, `Optional`, `Tuple`（大写） | Python 3.9+ 已有内置小写 |
| `# type: ignore` 到处加 | 说明设计有问题，解决根因 |
| 裸 `except Exception: pass` | 吞掉了真正的错误 |
| `time.sleep()` 在 async 函数里 | 应用 `await asyncio.sleep()` |
| `global` 变量存运行时状态 | 用 module-level 单例或依赖注入 |
| 注释解释"是什么" | 代码本身要可读；注释只解释"为什么" |
| 函数名带 `manager`/`handler`/`processor` | 太模糊，用动词+名词：`claim_jobs`、`run_sbatch` |
| 重复的 `try/except` 包裹同类操作 | 提取成 context manager 或 decorator |