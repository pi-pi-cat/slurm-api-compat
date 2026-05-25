# slurm-api-compat Document Set

This directory contains the handoff documents for implementing `slurm-api-compat`.

`slurm-api-compat` is a replacement service for direct Slurm API calls from the existing Job Management Service (JMS). It keeps the JMS-facing API compatible with the subset of Slurm API currently used by JMS, but internally protects Slurm by using a durable queue, explicit rate limits, and controlled command execution.

Target Slurm environments:

- `21.08.8-2`
- `23.02.8`

Important note: the service must support both versions through runtime capability detection. In particular, `scontrol --json` is documented in `23.02.8` but not in `21.08.8-2`, so the implementation must be able to fall back to `scontrol -o show job`.

Read in this order:

1. [01-context-and-requirements.md](01-context-and-requirements.md)
2. [02-architecture-blueprint.md](02-architecture-blueprint.md)
3. [03-api-contract.md](03-api-contract.md)
4. [04-state-machine-and-reliability.md](04-state-machine-and-reliability.md)
5. [05-slurm-command-strategy.md](05-slurm-command-strategy.md)
6. [06-implementation-plan.md](06-implementation-plan.md)
7. [07-ai-implementation-prompt.md](07-ai-implementation-prompt.md)

Primary implementation rule: keep the first version small. Implement only the submit/query/cancel subset JMS actually uses.
