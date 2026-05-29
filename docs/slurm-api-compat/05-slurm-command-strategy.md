# Slurm Command Strategy

Target Slurm environments:

- `21.08.8-2`
- `23.02.8`

Because Slurm command behavior can vary by build and site configuration, the implementation must run capability probes at startup or deployment time.

## Capability Probe

Probe these commands:

```bash
sbatch --help | grep -E -- '--parsable|--comment'
scontrol --help | grep -E -- '--json'
sacct --helpformat | grep -E 'JobIDRaw|State|ExitCode|Submit|Start|End|Elapsed'
```

If `scontrol --json` is unavailable, use `scontrol -o show job`.

Known version expectation:

- `21.08.8-2`: `sbatch --parsable`, `sbatch --comment`, and `sacct -P` are documented. `scontrol --json` is not documented in the public archive, so expect to use `scontrol -o show job` unless the target build proves otherwise.
- `23.02.8`: `sbatch --parsable`, `sbatch --comment`, `sacct -P`, and `scontrol --json` are documented. Still probe at runtime instead of hard-coding support.

## Submit

Use:

```bash
sbatch --parsable [safe options] <script_path>
```

`--parsable` makes stdout contain only the job id and cluster name if present, which is safer than parsing text like:

```text
Submitted batch job 12345
```

Expected output examples:

```text
12345
12345;cluster_name
```

Parse only stdout. Treat non-zero exit as definite submit failure unless timeout or process-level failure makes the result ambiguous.

Recommended additional option:

```bash
--comment=compat:<compat_job_id>
```

The `compat:` prefix makes callback parsing explicit and avoids confusing a user-supplied comment with a compat identity. Only include `--comment` if the target Slurm version and policy allow it.

Rules:

- Build argv arrays, never shell strings.
- Use a temporary script file or an approved spool path.
- Clean up script files only after submit result is known.
- Redact script content from logs.
- Apply submit concurrency and QPS limits before running the command.

## Submit Output Parsing

Algorithm:

1. Trim stdout.
2. If stdout contains `;`, split once and use the first token as `slurm_job_id`.
3. Otherwise use the full trimmed stdout.
4. Accept only numeric job ids or Slurm array ids if arrays are supported by the submit payload.
5. If stdout does not match expected form, treat as `SLURM_COMMAND_FAILED`.

## Active Query

Preferred:

```bash
scontrol show job --json <job_id>
```

Fallback:

```bash
scontrol -o show job <job_id>
```

Notes:

- `scontrol show job` sends an RPC to `slurmctld`.
- It must be concurrency limited.
- It should only be used for jobs that may still be active.
- Do not use it as the normal path for high-QPS query traffic.

`scontrol -o` parsing should expect key-value tokens such as:

```text
JobId=12345 JobName=name JobState=RUNNING ...
```

Parse only fields needed by JMS.

## History Query

Use:

```bash
sacct -j <job_id> -P -n --format=JobIDRaw,State,ExitCode,Submit,Start,End,Elapsed
```

`-P` means parsable2 output: pipe-delimited without trailing pipe.

Notes:

- `sacct` depends on Slurm accounting configuration.
- It may lag behind real-time job completion.
- It should be used after `scontrol` cannot find a job or when local state suggests the job is complete.
- Limit `sacct` concurrency separately from `scontrol`.

Parsing:

```text
JobIDRaw|State|ExitCode|Submit|Start|End|Elapsed
12345|COMPLETED|0:0|2026-05-25T10:00:00|2026-05-25T10:01:00|2026-05-25T10:02:00|00:01:00
```

For jobs with steps, `sacct` may return multiple rows. Prefer the row where `JobIDRaw` equals the requested top-level job id. Ignore `.batch` and `.extern` rows unless JMS explicitly needs step-level status.

## Cancel

Use:

```bash
scancel <job_id>
```

For array jobs:

```bash
scancel <array_job_id>
scancel <array_job_id>_<array_task_id>
```

Rules:

- Only run `scancel` after `slurm_job_id` exists.
- For local queued jobs, cancel by local state update only.
- Treat "already finished" or "invalid job id" carefully: query final state before converting to hard failure.
- Retry timeout failures with bounded backoff.

## Prolog And Epilog

Keep existing JMS prolog/epilog callbacks.

Use them only as job lifecycle event notifications after a job has entered Slurm.

Do not put heavy logic in prolog/epilog. Slurm documentation says prolog/epilog scripts should be short and should not call Slurm commands such as `squeue`, `scontrol`, or `sacctmgr`.

Recommended event sequence:

```text
submit accepted:
  slurm-api-compat -> JMS: compat_job_id queued

sbatch success:
  slurm-api-compat -> JMS: compat_job_id bound to slurm_job_id

job starts/ends:
  prolog/epilog -> JMS: runtime or terminal event using job_id=compat_job_id

miss/recovery:
  slurm-api-compat reconciler -> scontrol/sacct -> update local mapping or expose stale state
```

Recommended Prolog/Epilog parsing:

```bash
comment="${SLURM_JOB_COMMENT:-}"
case "$comment" in
  compat:*) job_id="${comment#compat:}" ;;
  *) job_id="${SLURM_JOB_ID:-$SLURM_JOBID}" ;;
esac
```

## Security

Command execution must be safe:

- No `shell=True`.
- No string concatenation for commands.
- Validate option names against an allowlist.
- Reject unknown `sbatch_options` unless explicitly supported.
- Do not allow arbitrary raw Slurm CLI flags from clients in MVP.
- Run commands as the intended user only if the deployment model supports this safely.

If user impersonation is required, design and review it separately. It affects security and auditability.

## References

Use official Slurm docs during implementation.

Version-specific archives:

- 21.08.8-2 sbatch: https://slurm.schedmd.com/archive/slurm-21.08.8-2/sbatch.html
- 21.08.8-2 scontrol: https://slurm.schedmd.com/archive/slurm-21.08.8-2/scontrol.html
- 21.08.8-2 sacct: https://slurm.schedmd.com/archive/slurm-21.08.8-2/sacct.html
- 21.08.8-2 scancel: https://slurm.schedmd.com/archive/slurm-21.08.8-2/scancel.html
- 21.08.8-2 High Throughput: https://slurm.schedmd.com/archive/slurm-21.08.8-2/high_throughput.html
- 23.02.8 sbatch: https://slurm.schedmd.com/archive/slurm-23.02.8/sbatch.html
- 23.02.8 scontrol: https://slurm.schedmd.com/archive/slurm-23.02.8/scontrol.html
- 23.02.8 sacct: https://slurm.schedmd.com/archive/slurm-23.02.8/sacct.html
- 23.02.8 scancel: https://slurm.schedmd.com/archive/slurm-23.02.8/scancel.html
- 23.02.8 High Throughput: https://slurm.schedmd.com/archive/slurm-23.02.8/high_throughput.html

Current docs for cross-checking:

- sbatch: https://slurm.schedmd.com/sbatch.html
- scontrol: https://slurm.schedmd.com/scontrol.html
- sacct: https://slurm.schedmd.com/sacct.html
- scancel: https://slurm.schedmd.com/scancel.html
- Prolog/Epilog: https://slurm.schedmd.com/prolog_epilog.html
- High Throughput: https://slurm.schedmd.com/high_throughput.html
