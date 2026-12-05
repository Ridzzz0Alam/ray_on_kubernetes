# Demo: submitting jobs through the API and the `rkp` CLI (Phase 2)

Teams never touch `kubectl`. They submit a script with the `rkp` CLI (or the Python SDK), and the FastAPI service
turns it into a `RayJob` in the team's own namespace, follows it to the end, keeps its logs and cleans up. A team's
API key only ever reaches its own jobs.

Recorded 2026-11-23 on the dev laptop (single-node kind, KubeRay 1.7.2, Ray 2.59.0).

## How it works

- **API** ([`platform_api/`](../../platform_api/)): `POST /jobs`, `GET /jobs`, `GET /jobs/{id}`,
  `GET /jobs/{id}/logs`, `DELETE /jobs/{id}`, `GET /healthz`. Logs are structured JSON.
- **Auth:** the `X-API-Key` header maps to a team, and the team *is* the namespace. The namespace is never taken
  from the request body. Keys live in the git-ignored `config/api_keys.yaml` (`make keys`).
- **Spec → manifest:** a Pydantic `JobSpec` (entrypoint, files, workers, cpu, memory, retries) is turned into a
  RayJob by [`platform_api/manifests.py`](../../platform_api/manifests.py). The submitted files travel in a ConfigMap
  owned by the RayJob. All Kubernetes calls go through one module, [`platform_api/k8s.py`](../../platform_api/k8s.py),
  so unit tests swap in a fake.
- **Registry + reconciler:** every job is a row in SQLite (`.rkp/registry.db`) with its state and timestamps. A
  reconciler loop polls every 5s, records state changes, and when a job ends copies the driver logs into SQLite and
  deletes the RayJob. Owner references then remove the cluster, the submitter pod and the code ConfigMap.
- **CLI** ([`sdk/cli.py`](../../sdk/cli.py)): `rkp submit | status | logs | cancel | list`. `submit` follows the job
  until it ends (`--no-wait` to return at once) and takes `--workers`, `--cpu`, `--memory`, `--retries`, with
  script arguments after `--`.

## Run it

```bash
make up && make teams && make keys      # once
make api                                # in another terminal: the API on 127.0.0.1:8000
uv run rkp submit --team team-a workloads/hello.py
uv run rkp logs <id> --team team-a
uv run rkp list --team team-a
uv run rkp status <id> --team team-b    # another team's key → 403
```

## Output

A real run of the hello workload ([`workloads/hello.py`](../../workloads/hello.py): 6 one-CPU tasks that report
which pod they ran on):

```console
$ rkp submit --team team-a workloads/hello.py
0e639b3a
[    0s] SUBMITTED
[    2s] PENDING
[   42s] RUNNING
[   62s] SUCCEEDED  (Job finished successfully.)
$ rkp logs 0e639b3a | grep -v '^20'
task 0 ran on rkp-0e639b3a-vqh2s-cpu-worker-z8ngf
task 1 ran on rkp-0e639b3a-vqh2s-cpu-worker-27wsm
...
hello from rkp
$ rkp cancel <id>          # deletes the RayJob, state → CANCELLED
$ rkp status <id> -t team-b
error: HTTP 403: job <id> belongs to another team
```

Most of the 40s in PENDING is the head and worker pods starting on 2 cores. The tasks then take 5s each.

## Recorded results

| Check | Result |
|---|---|
| Hello via the CLI | PENDING at 2s → RUNNING at 42s → **SUCCEEDED at 62s**, driver logs available through `rkp logs` |
| Cancel a running job | State **CANCELLED**, and the namespace was empty within **10s** |
| Team isolation | Team-b's key got **403** on GET, on logs and on DELETE of a team-a job |
| Node RAM, peak | **4.49 GiB** |
| Tests | 43 unit tests against a fake Kubernetes client, plus 2 end-to-end tests on kind (submit → SUCCEEDED with logs and clean-up; cancel while RUNNING). `make test-k8s` took 1m45s |

The end-to-end tests are `test_hello_succeeds_with_driver_logs_and_cleanup` and `test_cancel_running_job` in
[`tests/test_k8s_e2e.py`](../../tests/test_k8s_e2e.py). The 403 cases are unit-tested in
[`tests/test_api.py`](../../tests/test_api.py).

## What it showed

- **KubeRay runs the entrypoint through a shell.** `cd x && python y` ran only the `cd`, and the job still
  "succeeded". The API now rejects `; & | < > $` and backticks in entrypoints and runs `env -C <dir> <cmd>` instead.
- **The head needs more memory than it looks.** A 1.5 Gi head limit got the JobSupervisor OOM-killed by Ray's memory
  monitor, so the head went to 2 Gi (3 Gi from Phase 3 on).
- A job shorter than the 5s poll can skip RUNNING in the `--wait` output; its `started_at` still comes from Ray's own
  record, so queue-time numbers stay right.
- Driver logs often start with a harmless "infeasible resource requests" line: the driver starts before the workers
  have joined.
