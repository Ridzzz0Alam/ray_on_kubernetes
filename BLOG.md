# I Built a Multi-Team ML Platform on a 2-Core Laptop, Then Rented a GPU for 57 Cents

*How far can you push Kubernetes, Ray and PyTorch on an old laptop with no GPU, and what happens when
you finally move the same platform onto a real NVIDIA T4?*

---

There's a quiet assumption in ML infrastructure: if you want to practise the real thing (distributed
training, autoscaled serving, multiple teams sharing a cluster), you need a real cluster first. A cloud
account, a few nodes, ideally some GPUs.

I wanted to test that assumption. My machine is an aging laptop with an Intel i7-7500U: **2 cores,
4 threads, 15 GB of RAM and no GPU at all**. On it, I wanted to build a small but genuine self-service
ML platform:

- distributed PyTorch training that **survives crashing workers**,
- model serving that **scales up under traffic** and back down when it stops,
- **strict isolation** between teams, so one team can't starve another,
- live **Grafana dashboards** and a **per-team cost report**,
- and, at the end, proof that the same platform runs on a **real cloud GPU** without code changes.

This is the story of building it, the numbers it produced, and the things that broke along the way.
Spoiler: it fit, just barely, and the GPU run cost me 57 cents.

## The idea: hand over a script, get a running job

The problems I was targeting are the ones every team sharing a cluster eventually hits:

1. **Friction.** Running distributed training means writing Kubernetes YAML and learning Ray internals
   before you can run a single experiment.
2. **Fragility.** One crashed or preempted worker can throw away hours of training.
3. **Noisy neighbours.** One team's giant hyperparameter sweep eats the cluster, and everyone else waits.
4. **Opacity.** Afterwards, nobody can say how long jobs waited, what a team used, or what it cost.

So the platform's promise is simple. A team hands over a Python script and a few resource numbers:

```console
$ rkp submit --team team-a workloads/train --script train.py -- --profile tiny --epochs 2
```

From there the platform does the rest. It spins up a dedicated Ray cluster on Kubernetes in that team's
namespace, checkpoints every epoch, retries failures, and later serves the trained model with
autoscaling. The stack is kind, KubeRay, Ray Train, Ray Serve, PyTorch, FastAPI, SQLite, Prometheus,
Grafana, uv and GitHub Actions.

## The real constraint: 7 GiB

Everything had to fit in roughly **3 CPUs and 7 GiB of RAM**, leaving the laptop usable. That one
number shaped every decision:

- **One Kubernetes node.** A single-node kind cluster, no extra worker nodes.
- **One Ray cluster at a time.** Training *or* serving, not both, unless a demo specifically needs it.
- **A tiny model.** `prajjwal1/bert-tiny` (about 4 million parameters), so a full training run takes
  minutes, not hours. DistilBERT exists, but only as an opt-in.
- **Minimal monitoring.** Prometheus and Grafana idle at about 0.3 GB and get switched off before heavy runs.
- **Hunting hidden overhead.** I even started Ray heads with `--no-monitor` to drop an unused autoscaler
  process, saving about 115 MB per cluster.

In the end, training peaked at **6.9 GiB**. With monitoring on it hit **7.01 GiB**, which is why
monitoring stays off during training. Here's where the memory goes:

![Memory budget breakdown](docs/diagrams/memory-budget.svg)

The surprise was the **Ray head node**. It's the single biggest consumer, heavier than both training
workers combined, even though no training runs on it. It carries the driver, Ray's Global Control
Store, the dashboard and its background agents. That's a fixed tax on every Ray cluster: on this
laptop, a second job doesn't cost "one more model", it costs another 1.4–2.8 GiB head.

A note on measuring honestly: tools like `docker stats` include the kernel's file cache, which grows
every time you read a dataset and can be freed at any moment. That made memory look 0.3–0.4 GB worse
than it was. Every number here is `memory.current − active_file − inactive_file` from the node's
cgroup: only the memory that truly has to fit.

## How it's put together

![System architecture](docs/diagrams/architecture.svg)

The platform is a handful of small pieces, each with one job:

- **The `rkp` CLI and Python SDK**: `submit`, `status`, `logs`, `cancel`, `list`, `cost` and `serve`.
- **A FastAPI service** that turns an API key into a team and a namespace, validates the request,
  builds the Ray resources, and ships the user's code in a ConfigMap.
- **An admission controller** that checks every job against the team's quota *before* creating anything
  in Kubernetes.
- **A SQLite job registry** that remembers every job, its timestamps and its logs, long after the
  Kubernetes objects are gone.
- **A reconciler** loop (every 5 seconds) that syncs job state, saves logs and admits waiting jobs.
- **The KubeRay operator**, which creates and deletes the Ray head and worker pods.
- **A namespace per team**, each with a `ResourceQuota` and a `LimitRange`.

Two rules keep it clean. **Users never talk to Kubernetes directly**: the API creates everything, and
the `RayJob` owns everything belonging to a run, so deleting it cleans up the cluster, the submitter
pod and the code in one go. And **nothing permanent lives in Kubernetes**: custom resources hold live
state, SQLite holds history. That's what keeps queue times and bills accurate after every pod is gone.

## My first job

Here's a real run of the smoke test, six tiny tasks spread over two worker pods:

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
$ rkp status <id> -t team-b
error: HTTP 403: job <id> belongs to another team
```

![Job lifecycle](docs/diagrams/job-lifecycle.svg)

Behind the scenes, the CLI sends the script to the API with the team's key. The API looks up the team
(it **never** trusts a namespace from the request body), saves a row in SQLite and creates a `RayJob`.
KubeRay boots a fresh Ray cluster, runs the script and shuts the cluster down. The reconciler records
each state change, copies the logs when the job ends, and deletes the `RayJob`, and Kubernetes sweeps
away everything underneath it.

Those 40 seconds in PENDING are Kubernetes starting pods on two cores. It's the price of giving every
job its own isolated Ray cluster, paid once per job.

## Training, and making it survive crashes

Next, a real workload: fine-tuning a sentiment classifier on Amazon reviews (about 4,000 training and
1,000 evaluation examples). Ray Train splits the work over two workers on PyTorch's CPU `gloo` backend,
each pinned to one thread so they don't fight over two cores.

```console
$ rkp submit --team team-a workloads/train --script train.py -- --profile tiny --epochs 2
[    0s] SUBMITTED
[    6s] PENDING
[   40s] RUNNING
[  146s] SUCCEEDED  (Job finished successfully.)
$ rkp logs <id> | grep 'rank 0'
[rank 0] {'epoch': 1, 'train_loss': 0.5165, 'eval_loss': 0.3447, 'eval_accuracy': 0.851, 'epoch_seconds': 35.8}
[rank 0] {'epoch': 2, 'train_loss': 0.2303, 'eval_loss': 0.3455, 'eval_accuracy': 0.853, 'epoch_seconds': 35.7}
```

**85.3% accuracy** on held-out reviews, the same in three separate runs. Mid-run, the Ray dashboard shows
both workers at about 97% CPU: two cores, two saturated workers, nothing wasted.

![Ray dashboard during training with head and 2 workers](docs/screenshots/phase-9/ray-dashboard-training-nodes.jpg)

Where does a 2m13s job actually spend its time?

![Where a training job's time goes](docs/diagrams/job-timing.svg)

About a quarter of it goes to starting the Ray cluster before my code even runs. That's the classic
trade-off of throwaway clusters: on a laptop, 33 seconds of start-up buys total isolation and zero
idle memory between runs. On a busy production cluster with many short jobs, I'd reach for warm pools
or a shared cluster instead.

### Killing a worker on purpose

A training platform that loses everything on a crash isn't worth much, so failures are handled at two
levels:

| Failure | Handled by | Effect |
|---|---|---|
| A worker pod dies mid-epoch | Ray Train `FailureConfig(max_failures=3)` | The worker group restarts from the last checkpoint; the job stays RUNNING |
| The whole job crashes | RayJob `backoffLimit` | A fresh cluster with the same storage path resumes from the checkpoint |
| A user cancels | The API deletes the RayJob | Every pod is torn down; the job is CANCELLED |

![Fault tolerance](docs/diagrams/fault-tolerance.svg)

The subtle part is *what* gets restored. Every run starts with `ray.train.get_checkpoint()` and restores
not just the model weights but the **optimizer state, the learning-rate schedule and the epoch
counter**. Restore only the weights and the learning rate silently resets and finished epochs run again.

To prove it rather than assume it, a chaos script waits for the epoch-1 checkpoint to land on disk, then
force-deletes a worker pod in the middle of epoch 2. In the recorded run, rank 1 hit a `gloo` connection
reset, Ray Train logged `Error count: 1 (max allowed: 3)`, restarted the workers from the epoch-1
checkpoint, and finished at **85.6% accuracy in about 2m50s**, against roughly 2m27s with no crash. The
only thing lost was the interrupted partial epoch.

## Keeping teams from stepping on each other

![Admission flow](docs/diagrams/admission-flow.svg)

Multi-tenancy is really two problems: **isolation** and **fairness**.

**Isolation** is enforced in the API. Every request is locked to the namespace of the caller's API key,
so team-b gets an immediate `403` if it tries to look at, read logs from or cancel a team-a job. Inside
Kubernetes, RBAC restricts the API's ServiceAccount to Ray resources in `team-*` namespaces only, which
the test suite checks with `kubectl auth can-i`.

**Fairness** was the more interesting design problem. Each team gets a quota of 2 CPUs and 4 GiB of
memory. Kubernetes normally checks quotas one *pod* at a time, which is dangerous for Ray: a Ray job is a
gang of pods (head, workers, submitter). If two jobs each grab their head pods first and fill the quota,
neither has room for its workers, and both deadlock.

So the API checks `current usage + the whole job` before creating a single object:

- **It fits** → it becomes a `RayJob` right away.
- **It doesn't fit yet** → it waits as `QUEUED` in a per-team FIFO queue in SQLite. No Pending pods
  clutter the cluster, and the reconciler admits it as soon as there's room.
- **It can never fit** (bigger than the whole quota) → an immediate `422` with the numbers.
- **A serving request doesn't fit** → a `409` rather than a queue, which the CLI retries briefly when
  a just-finished job's pods are still shutting down.

![Multi-tenancy](docs/diagrams/multi-tenancy.svg)

Then I tried to break it. In the noisy-neighbour demo, team-a floods the cluster with three back-to-back
jobs while team-b submits just one. Team-a's queue times grew with every job it piled on: **34s, 137s,
244s**. Team-b's stayed flat at **34s**, exactly what it is on an empty cluster, and its job finished
while two of team-a's were still waiting. Flooding the cluster only hurt the team doing the flooding.

## Serving, and a surprise bottleneck

![Serving and autoscaling](docs/diagrams/serving-autoscaling.svg)

A trained model is only useful once it's deployed. One command (`rkp serve create`) takes the latest
checkpoint from a finished training job and deploys it as a Ray Serve service behind `POST /predict`,
autoscaling between 1 and 3 replicas based on in-flight requests.

To test it, I ramped traffic from 1 to 20 concurrent clients. Replicas scaled **1 → 3** under load and
back **down to 1** about 38 seconds after the traffic stopped: **8,948 requests, zero errors**. Median
latency went from **12 ms** with one client to **205–210 ms** with twenty.

| Idle at 1 replica | Under 20 clients at 3 replicas |
|---|---|
| ![Serve at 1 replica](docs/screenshots/phase-9/ray-dashboard-serve-1-replica.jpg) | ![Serve at 3 replicas](docs/screenshots/phase-9/ray-dashboard-serve-3-replicas.jpg) |

Then the surprise: throughput flattened at **80–95 requests per second** whether 1 or 3 replicas were
running. More replicas, same throughput. Why?

The replicas weren't busy at all (27–36% CPU each). The bottleneck was the **front door**. All traffic
went through one `kubectl port-forward` into Ray Serve's single Python HTTP proxy, on a head node with
one CPU, and that proxy sat at **100% of a core**. `bert-tiny` answers in a few milliseconds, so the
proxy ran out of CPU long before the model did. Autoscaling still did its job, and a second run on
another day reproduced the exact pattern. Making extra replicas count would take heavier per-request
work (DistilBERT, or request batching), several proxies behind a real load balancer, and a bigger head.

## Seeing everything, and sending the bill

![Observability and cost](docs/diagrams/observability-cost.svg)

A shared platform you can't see into is a black box. Prometheus scrapes the API, the Ray pods and
`kube-state-metrics`, and Grafana shows job counts, queue times, runtimes, CPU use, replicas and how
close each team is to its quota.

One design choice matters here: finished `RayJob` objects are deleted, so the API computes its metrics
**from SQLite** every time Prometheus scrapes it. The numbers survive restarts and always agree with the
CLI. Replaying the noisy-neighbour demo with monitoring on makes the isolation visible at a glance:
team-a's queue time climbs in steps from 34s to 141s to 246s, while team-b's stays flat at 33s.

![Grafana queue time per team during the noisy-neighbour demo](docs/screenshots/phase-7/grafana-noisy-neighbour-queueing.jpg)

**The bill** is where the registry really pays off. `rkp cost` multiplies each job's requested CPU and
memory by the time it actually held them, using configurable rates. Queued jobs hold no pods and cost
nothing. Here's the real output from an hour of the quickstart:

```console
TEAM        JOBS  SVCS  CPU-HOURS   GB-HOURS       COST
team-a         2     2      0.089      0.204     0.0025 USD
team-b         0     0      0.000      0.000     0.0000 USD
total                       0.089      0.204     0.0025 USD
```

## A GPU that doesn't exist

The laptop has no GPU, but I still wanted to show GPU scheduling. So the node advertises one *simulated*
GPU (`example.com/gpu: 1`), using exactly the mechanism a real NVIDIA device plugin uses. A job that asks
for `gpus: 1` gets a worker that claims it.

The chip is fake, but the scheduling is completely real. Each team's quota allows one GPU, and the node
has only one, so the teams contend for it. While team-a held it, team-b's GPU job sat Pending for
**150 seconds**, and `rkp status` showed exactly why: `Insufficient example.com/gpu`. Meanwhile a normal
CPU job from team-b, submitted at the same moment, sailed through in **36 seconds**.

![Grafana simulated GPUs used vs quota during the contention demo](docs/screenshots/phase-8/grafana-gpu-contention-quota.jpg)

Which left one question hanging: does the platform work on a *real* GPU?

## Renting a real GPU: harder than training on it

I expected this part to be the easy one. Rent a GPU, run the job, done. It turned out that the training
was the quick part, and *getting* a GPU took over a week.

**Week one: permission.** A new AWS account starts with a quota of **zero** GPU vCPUs. I asked for 4,
just enough for one `g4dn.xlarge` with a single NVIDIA Tesla T4. The request was denied the next day with
AWS's standard "ramp up gradually" reply. I appealed with the exact plan (one instance, one short
session, same-day teardown, a $5 budget alert), and it was approved the following day.

**Preparing everything before spending a cent.** Meanwhile I built all the real-GPU wiring locally. One
switch, `RKP_GPU=sim|nvidia`, picks the Kubernetes resource name, how Ray starts, and which image to use.
A CUDA build of the runtime image was added, and the training script learned a `--gpu` flag. For the
cloud side I kept it deliberately boring: **one EC2 instance running single-node k3s**, not a managed
EKS cluster. One machine is one thing to delete, with no control-plane fee and the same single-node
layout as on the laptop. Two safety nets sat underneath: the instance **switches itself off after
4 hours, and switching off means deleting**, and my teardown script refuses to say "clean" until
nothing is left.

**Thursday: no GPUs anywhere.** Having quota doesn't mean there's a GPU free. On a Thursday morning,
every launch was refused with `InsufficientInstanceCapacity`, for the T4 and for the L4 fallback, in all
three Frankfurt data centres. A two-hour retry loop got nowhere, and I gave up for the day. No instance
ever started, so nothing was billed.

I also learned not to trust one AWS metric. The *Spot placement score* is supposed to predict, from 1 to
10, how likely a launch is to succeed, and it said **1** everywhere. But for a new account the score is
capped by the account's *Spot* quota, which for GPUs was zero. It would have said 1 no matter how many
GPUs were free. The only real test is to try, and a failed launch costs nothing.

**Saturday: first try.** I retried on a Saturday morning, when European demand is lowest. The score
still said 1 everywhere, and the T4 launched on the very first attempt.

**Then the disk filled up.** The first setup run crashed while building the CUDA image: `no space left on
device`. The AWS deep-learning machine image already uses half of the 100 GB disk, and the build needed
another 30 GB. Meanwhile, the instance came with a **115 GB local NVMe disk sitting completely empty**.
I moved Docker's image store onto it. The second attempt failed differently, because Docker's build cache
still pointed at the files I'd just moved, so the script now clears that too. The third attempt worked.
Those three attempts took about 40 minutes, which is a very honest picture of cloud GPU work.

### What happened on the GPU, in nine screenshots

![Bootstrap highlights](docs/screenshots/phase-8/aws-gpu-01-bootstrap.jpg)

**1. Setup.** The machine reports a **Tesla T4 with 15 GB** and a driver new enough for CUDA 13. Docker
moves onto the NVMe disk (109 GB free there, 44 GB left on the main disk). Kubernetes now lists
`nvidia.com/gpu: 1`, the CUDA image builds, and both teams get quotas counted in real GPUs.

![GPU smoke pod](docs/screenshots/phase-8/aws-gpu-02-smoke-test.jpg)

**2. The smoke test.** Before involving Ray at all, a throwaway pod asks for one GPU and asks PyTorch what
it sees: `Tesla T4 sm_75`, then a matrix multiplication on the GPU. If the driver or the PyTorch build
were wrong, I'd find out here in one minute, not deep inside a training job.

![The GPU as a Kubernetes resource](docs/screenshots/phase-8/aws-gpu-03-node-gpu.jpg)

**3. The GPU as a Kubernetes resource.** The node offers 4 CPUs, 16 GB and **one GPU**, and that GPU is
fully taken (1 of 1) by the training job's worker. At the bottom, team-a's quota reads
`requests.nvidia.com/gpu 1 / 1`. The quota rules I built against a fake GPU now guard real hardware,
with no code changes.

![bert-tiny on the T4](docs/screenshots/phase-8/aws-gpu-04-tiny-job-t4.jpg)

**4. The same job, on the GPU.** Same `rkp submit` command, now asking for one GPU worker. The model moves
to `cuda:0`, and the two epochs take **2.2 and 1.5 seconds**, against 33.8 and 35.4 on the laptop: about
**20 times faster**. Accuracy: 85.0%, against 85.3% on two CPU workers.

But look at the whole job: **112 seconds** from submit to done, against 2m13s–2m27s on the laptop. The
epochs flew, yet `bert-tiny` is so small that starting the cluster and loading the model still dominate.
A GPU only earns its keep when you give it real work.

![nvidia-smi during training](docs/screenshots/phase-8/aws-gpu-06-nvidia-smi-training.jpg)

**5. Real work.** So I gave it DistilBERT, about 15 times bigger. Now `nvidia-smi` shows the T4 at **99%
utilisation, drawing 63 of its 70 watts**, using 2.3 GB of memory. The only process on it is
`ray::RayTrainWorker`, running inside a Kubernetes pod.

![Ray dashboard cluster view](docs/screenshots/phase-8/aws-gpu-05-ray-dashboard-cluster.jpg)

**6. Ray's view.** The Ray dashboard shows the job's two nodes: the head, coordinating at 11% CPU, and the
GPU worker at 100% CPU feeding the GPU at 99%. One quirk: the head *also* shows 99% GPU. It's the same
physical T4. Every pod using this image can *see* the GPU, even though only the worker asked for it and
only the worker uses it. In production, a `RuntimeClass` would hide the GPU from pods that don't request one.

![Ray dashboard jobs view](docs/screenshots/phase-8/aws-gpu-07-ray-dashboard-jobs.jpg)

**7. The job itself**, running for 1m13s, with the command the platform generated for it.

![DistilBERT on the T4](docs/screenshots/phase-8/aws-gpu-08-distilbert-job-t4.jpg)

**8. The payoff.** One DistilBERT epoch took **43 seconds** and reached **92.5% accuracy**, seven points
above `bert-tiny` on the same 1,000 reviews. On two laptop cores, this model is too slow to iterate with.
That's the real argument for a GPU: not running a tiny model faster, but making a better model practical.

![Teardown](docs/screenshots/phase-8/aws-gpu-09-teardown-clean.jpg)

**9. The most important screenshot.** The teardown script deletes the instance, the firewall rule and the
SSH key, checks that nothing tagged for the project is left, and prints **clean**. I then double-checked
all 17 AWS regions my account can use: nothing left anywhere.

### The bill

| | My laptop (2 CPU workers) | AWS g4dn.xlarge (1× T4) |
|---|---|---|
| bert-tiny, time per epoch | 33.8s / 35.4s | **2.2s / 1.5s** |
| bert-tiny, accuracy | 85.3% | 85.0% |
| bert-tiny, submit → done | 2m13s–2m27s | 112s |
| DistilBERT, 1 epoch | not practical | **43s, 92.5%** |
| GPU during training | none | 99%, 63 W / 70 W, 2.3 GB |

The instance ran for **50.6 minutes**. Total cost: **about $0.57**. And the platform needed **zero code
changes**: the same API, CLI, quotas, checkpoints and reconciler, with one switch set to `nvidia`. The only
fixes were in the setup script, never in the platform.

## The trade-offs I made on purpose

| Decision | Alternative | Why |
|---|---|---|
| **One Ray cluster per job** | One long-lived shared cluster | Clean isolation, per-job sizing, nothing idling, at the cost of start-up time |
| **An API in front of Kubernetes** | Give teams `kubectl` | Enforces team scoping, hides YAML, keeps history |
| **SQLite registry** | Read state from Kubernetes | Finished objects are deleted; queue time and cost need permanent timestamps |
| **Checkpoints on a host folder** | MinIO or S3 | Equivalent on one node and saves ~500 MB of RAM |
| **`bert-tiny` by default** | DistilBERT | Keeps every iteration under 10 minutes on 2 cores |
| **Every version pinned** | `latest` tags | Reproducible builds, enforced by a test |

None of these are free. Throwaway clusters add 30–40 seconds per job. Owning an API means owning its
failures. SQLite allows one writer. They're the right calls *for this laptop*, and each has a clear
production replacement (below).

## How I know any of this is true

Every number in this post comes from an automated test or a recorded run.

![Testing layers](docs/diagrams/testing-pyramid.svg)

There are **112 unit tests** that run without a cluster, and **17 end-to-end tests** that run against the
real kind cluster in about 17 minutes, including the worker-kill chaos test, the noisy-neighbour test and
RBAC checks. GitHub Actions runs the fast layers on every push. The one thing I deliberately *don't*
assert is latency: a millisecond threshold on a busy two-core laptop would test the laptop, not the
platform.

## What broke along the way

The clean numbers hide the bugs. These five taught me the most.

**1. Two sources of truth disagree for a few seconds.** At first, the API freed a job's quota the moment
it deleted the job. But Kubernetes keeps counting a job's pods until they've actually terminated, a few
seconds later. So the API admitted the next job too early, and Kubernetes refused its pods with
`exceeded quota`. On Grafana you could see memory briefly touch the 4 GiB ceiling.

![The quota hand-over gap, and the fix](docs/diagrams/quota-handover.svg)

The fix was to stop assuming the API knows better than the cluster. The API now also counts pods that
are still terminating, using the same rule Kubernetes uses internally, and a test checks that no
`exceeded quota` events happen.

**2. A worker that's slightly too small doesn't crash, it hangs.** Ray's own background processes use
about 0.45 GB per worker before any user code runs. With a 512Mi limit, Ray's memory monitor kept killing
my task, retrying it and killing it again. The job showed RUNNING forever, with no crash and no alert.
Lesson: measure a framework's baseline footprint before you size anything.

**3. Not everything unused can be switched off.** Dropping the autoscaler monitor saved 115 MB per head.
The next target, the unused Ray Client server (~112 MB), can't be disabled: setting its port to 0 crashes
the head. Some overhead just comes with the framework.

**4. Patching a node isn't instant.** After adding the simulated GPU, Kubernetes took 10–30 seconds to
actually offer it, so anything scheduled immediately saw zero GPUs. The setup now waits until the GPU
really shows up.

**5. The obvious metric can lie.** Summing Ray Serve's "healthy replica" metric undercounted replicas.
Switching the dashboard to the autoscaler's target replica count gave the true number.

## What I'd change for production

Every laptop shortcut has a named successor:

- **S3 or GCS for checkpoints**, because a host folder only works on one node.
- **SSO (OIDC) instead of API keys**, so real people have real identities.
- **Postgres instead of SQLite**, for more than one API replica.
- **A watch-based controller instead of polling every 5 seconds**, to scale to thousands of jobs.
- **Kueue** for proper fair sharing and preemption, instead of my hand-rolled queue.
- **Separate CPU and GPU node pools**, with taints and a `RuntimeClass`. The move from a simulated GPU to a
  real one is already proven; what's left is the multi-node plumbing.

## What I took away

- **You don't need a cluster to learn cluster engineering.** A tight budget actually *exposed* problems,
  such as the quota race, the hanging worker and the proxy bottleneck, that a big cluster would have hidden.
- **Measure, don't assume.** Page cache, framework overhead and misleading metrics all looked fine until
  I measured them properly.
- **On real GPUs, the hard part isn't the GPU.** Quotas, capacity, disks and drivers took far longer than
  the training. Simulating the GPU first meant the platform itself just worked when the real one arrived.

The whole project is open source: architecture notes, the build plan, all nine recorded demos and a
quickstart that trains, serves and prices a model in about six minutes:
**[github.com/Ridzzz0Alam/ray_on_kubernetes](https://github.com/Ridzzz0Alam/ray_on_kubernetes)**.
