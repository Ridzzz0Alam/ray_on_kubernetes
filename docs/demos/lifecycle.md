# Demo: checkpoint, resume, retry and cancel (Phase 4)

Training jobs survive failure. A worker pod killed mid-epoch costs only that partial epoch: Ray Train restarts the
worker group and resumes from the last checkpoint. A job that keeps crashing is retried a fixed number of times and
then marked FAILED with a clear message. A cancelled job leaves no pods behind.

Recorded 2026-11-24 on the dev laptop (single-node kind, KubeRay 1.7.2, Ray 2.59.0, `bert-tiny`).

## How it works

![Fault tolerance](../diagrams/fault-tolerance.svg)

| Failure | Handled by | Effect |
|---|---|---|
| A worker pod dies mid-epoch | Ray Train `FailureConfig(max_failures=3)` | The worker group restarts and training resumes from the last checkpoint. The job stays RUNNING |
| The whole job crashes | RayJob `backoffLimit` = the job's `retries` | A new Ray cluster with the same `storage_path` and run name, so it also resumes from the checkpoint |
| A user cancels | The API deletes the RayJob | The operator tears down every pod, and the state becomes CANCELLED |

- **Checkpoints** ([`workloads/train/train.py`](../../workloads/train/train.py)): after every epoch, rank 0 saves
  `{model, optim, sched, epoch}` to `state.pt` and hands it to `ray.train.report(..., checkpoint=...)`. Ray Train
  writes it to `/shared/checkpoints/<team>/<job-id>/checkpoint_<timestamp>/`, keeping the latest 2
  (`CheckpointConfig(num_to_keep=2)`).
- **Resume:** the training loop always starts with `ray.train.get_checkpoint()`. If there is one, it restores the
  model, the **optimizer and learning-rate schedule** and the **epoch counter**, not just the weights, and prints
  `[rank 0] resumed from checkpoint at epoch N`. So a crash costs at most one epoch, and the learning-rate schedule
  carries on where it was.
- **Status:** the reconciler reads KubeRay's count of failed attempts. A retrying job shows
  `RETRYING: attempt k of N failed`, and a job out of retries shows `FAILED: failed after N attempts: …`.
- **Chaos:** [`scripts/chaos_kill_worker.sh`](../../scripts/chaos_kill_worker.sh) `<team> <job-id>` waits for the
  first `checkpoint_<ts>/` directory to appear in `.shared` (the end of epoch 1), then force-deletes one worker pod,
  so the kill lands during epoch 2.

## Run it

```bash
make up && make teams && make keys && make data     # once
make api                                            # in another terminal

# 1. Kill a worker during epoch 2
uv run rkp submit --team team-a --no-wait workloads/train --script train.py -- --profile tiny --epochs 2
scripts/chaos_kill_worker.sh team-a <id>
uv run rkp status <id> --team team-a                # → SUCCEEDED
uv run rkp logs <id> --team team-a | grep -E 'resumed|rank 0'

# 2. A job that always crashes, with 2 retries
printf "raise SystemExit('boom')\n" > /tmp/fail.py
uv run rkp submit --team team-a /tmp/fail.py --workers 1 --memory 512Mi --retries 2    # → FAILED

# 3. Cancel during training
uv run rkp submit --team team-a --no-wait workloads/train --script train.py -- --profile tiny --epochs 2
uv run rkp cancel <id> --team team-a                # once the logs show '[rank 0]'
kubectl -n team-a get pods                          # → nothing left

# All three as automated tests:
make test-k8s
```

## Recorded results

| Scenario | Result |
|---|---|
| Worker pod killed during epoch 2 | Rank 1 got a gloo "connection reset", and the Train controller logged `Error count: 1 (max allowed: 3)`. It restarted the worker group, **resumed from the epoch-1 checkpoint**, and epoch 2 finished at **85.6%** accuracy. Submit → SUCCEEDED in about **2m50s**, against ~2m27s without the kill: only the partial epoch was lost |
| Always-failing entrypoint, `retries: 2` | **FAILED** with `failed after 3 attempts` (the first try plus 2 retries), no pods left |
| Cancel during training | **CANCELLED**, all pods gone |
| Tests | 46 unit tests and 5 end-to-end tests on kind, all passing. `make test-k8s` took **9m36s** |

The chaos run was done by hand and is the source of the numbers above. The same three scenarios run on every
`make test-k8s` as `test_training_survives_worker_kill_and_resumes`, `test_always_failing_job_is_retried_then_failed`
and `test_cancel_during_training_leaves_no_pods` ([`tests/test_k8s_e2e.py`](../../tests/test_k8s_e2e.py)). They
assert that the logs contain `resumed from checkpoint at epoch 1` and an epoch-2 line, that one or two
checkpoints are kept, that the failure message starts with `failed after 3 attempts`, and that no pods are left in
each case. Memory during the recovery wasn't measured.

## What it showed

- **Restore everything, not just the weights.** Restoring only the model would restart the optimizer state and the
  learning-rate schedule, so the "resumed" run would train differently from an uninterrupted one.
- **Never reuse a job ID as a run name.** Ray Train restores *any* existing run with the same `storage_path` and
  name. That's exactly how `backoffLimit` retries resume, but a "new" job with an old name would silently resume
  someone else's run. The run name is the job's unique ID.
- Ray writes `checkpoint_manager_snapshot.json` next to the `checkpoint_<ts>/` directories, so the chaos script and
  the tests match directories only (`checkpoint_2*/`).
- Ray echoes `[rank 0]` lines twice in the driver logs, so the tests check that a line is present rather than
  counting lines.
