# slurm-api-compat Document Set

This directory contains the handoff documents for implementing `slurm-api-compat`.

`slurm-api-compat` is a replacement service for direct Slurm API calls from the existing Job Management Service (JMS). It keeps the JMS-facing API compatible with the subset of Slurm API currently used by JMS, but internally protects Slurm by using a durable queue, explicit rate limits, and controlled command execution.

Target Slurm environments:

- `21.08.8-2`
- `23.02.8`

Important note: the service must support both versions through runtime capability detection. In particular, `scontrol --json` is documented in `23.02.8` but not in `21.08.8-2`, so the implementation must be able to fall back to `scontrol -o show job`.

Read in this order:

1. [01-context-and-requirements.md](docs/slurm-api-compat/01-context-and-requirements.md)
2. [02-architecture-blueprint.md](docs/slurm-api-compat/02-architecture-blueprint.md)
3. [03-api-contract.md](docs/slurm-api-compat/03-api-contract.md)
4. [04-state-machine-and-reliability.md](docs/slurm-api-compat/04-state-machine-and-reliability.md)
5. [05-slurm-command-strategy.md](docs/slurm-api-compat/05-slurm-command-strategy.md)
6. [06-implementation-plan.md](docs/slurm-api-compat/06-implementation-plan.md)
7. [07-ai-implementation-prompt.md](docs/slurm-api-compat/07-ai-implementation-prompt.md)

Primary implementation rule: keep the first version small. Implement only the submit/query/cancel subset JMS actually uses.

## Runtime Commands

Set `SLURM_COMPAT_DATABASE_URL` before running the service. Production
deployments should run the Alembic migration before starting API or worker
processes:

```bash
slurm-api-compat-migrate
uvicorn main:app
slurm-api-compat-worker
```

For local smoke tests only, `SLURM_COMPAT_AUTO_CREATE_SCHEMA=true` lets the API
and worker create the schema at startup. Leave it disabled in production so
schema changes go through migrations.

Useful worker settings:

```text
SLURM_COMPAT_SUBMIT_QPS
SLURM_COMPAT_WORKER_POLL_INTERVAL_SECONDS
SLURM_COMPAT_COMMAND_TIMEOUT_SECONDS
SLURM_COMPAT_SCRIPT_SPOOL_DIR
```
