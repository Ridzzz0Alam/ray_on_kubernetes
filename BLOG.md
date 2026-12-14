# I Built a Multi-Team ML Platform on a Local Setup, Then Rented a GPU for 57 Cents

*How far can you push Kubernetes, Ray, and PyTorch on a CPU-only local setup, and what happens
when you move the exact same platform onto a real NVIDIA T4?*

---

Most people in ML infrastructure share one quiet assumption. If you want to practice real platform
engineering (distributed training, autoscaled serving, and multiple teams sharing a cluster), you
need a big cloud cluster first. A cloud bill, several servers, and ideally a few GPUs.

I wanted to put that assumption to the test.

My test environment is a **CPU-only local setup** with no GPU and a strict resource cap. On that
single local machine, I set out to build a small but genuine self-service ML platform from scratch.
I wanted it to handle five real-world jobs.

- Distributed PyTorch training that **survives crashing workers** without losing progress.
- Model serving that **scales up under traffic** and scales back down when traffic stops.
- **Strict isolation** between teams so one team can never starve another.
- Live **Grafana dashboards** and an automatic **per-team cost report**.
- Proof at the end that the exact same platform runs on a **real cloud GPU** with zero code changes.

This is the story of building it, the real numbers it produced, and the unexpected bugs that broke
along the way. Here is the spoiler up front. Everything fit inside my local setup's tight resource
budget with almost no room to spare, and the real cloud GPU run cost me just 57 cents.

## Hand over a script, get a running job

When several ML teams share a Kubernetes cluster, four problems usually show up pretty fast.
Researchers end up fighting Kubernetes YAML and Ray config before they can run a single experiment.
If a worker pod gets killed or preempted, hours of training disappear. One team kicks off a large
hyperparameter sweep and starves everybody else. And afterward, nobody can really say how long jobs
sat waiting, how much compute each team burned, or what it cost.

I wanted a much simpler workflow. You hand over a Python script and a few resource flags in one
command.

```console
$ rkp submit --team team-a workloads/train --script train.py -- --profile tiny --epochs 2
```

From there, the platform takes over. It creates a temporary Ray cluster inside that team's
namespace, saves checkpoints after each epoch, retries failed jobs, and lets you serve the trained
model behind an autoscaling endpoint. Under the hood I used kind, KubeRay, Ray Train, Ray Serve,
PyTorch, FastAPI, SQLite, Prometheus, Grafana, uv, and GitHub Actions.

## Fitting everything into 7 GiB

To keep my local machine usable while the cluster was running, I set a hard ceiling of roughly
**3 CPUs and 7 GiB of RAM** for the whole stack. That limit forced a few practical choices.

- A single-node kind cluster with no extra worker nodes.
- Running either training or serving at a time, rather than both together, except in the small
  multi-tenancy demos.
- Using `prajjwal1/bert-tiny` (around 4 million parameters) as the default model so training takes
  minutes instead of hours. DistilBERT is wired up too, just opt-in.
- Keeping Prometheus and Grafana stripped down to about 0.3 GB idle, and turning them off before
  heavy training runs.
- Passing `--no-monitor` to Ray head nodes to turn off an unused autoscaler process, which saved
  about 115 MB per cluster.

Training ended up peaking at **6.9 GiB**. Turning monitoring on during training pushed it to
**7.01 GiB**, so I leave monitoring off when training. Here's where the memory goes.

![Memory budget breakdown](docs/diagrams/memory-budget.svg)

The biggest surprise was the **Ray head node**. Even though no training runs on it, the head took
more RAM than both training workers put together. It holds the job driver, Ray's Global Control
Store, the dashboard, and a bunch of background agents. That overhead repeats for every Ray cluster
you start, so running a second job in a tight local setup adds another 1.4 to 2.8 GiB just for the
second head node.

Measuring memory properly mattered too. `docker stats` includes the Linux kernel's file cache,
which balloons when a job reads a dataset and can be reclaimed anytime. That made usage look 0.3 to
0.4 GB higher than it actually was. Every memory number in this post comes from reading
`memory.current - active_file - inactive_file` straight out of the node's cgroup, so it only counts
memory that can't be freed.

## How it's put together

![System architecture](docs/diagrams/architecture.svg)

The platform is a handful of small pieces.

- `rkp` is a thin CLI and Python SDK for `submit`, `status`, `logs`, `cancel`, `list`, `cost`, and
  `serve`.
- A FastAPI service maps each API key to a team and namespace, validates the job spec, builds the
  Ray manifests, and packs user scripts into a ConfigMap.
- An admission check compares each incoming job against the team's quota before creating anything
  in Kubernetes.
- A SQLite database stores every job, its timestamps, and its logs so the history survives after
  the Kubernetes objects get deleted.
- A reconciler loop runs every 5 seconds to sync job state into SQLite, pull logs when a job ends,
  delete finished jobs, and admit queued ones.
- The KubeRay operator creates and cleans up the Ray head and worker pods.
- Each team gets its own Kubernetes namespace with a `ResourceQuota` and `LimitRange`.

Two ground rules kept the design manageable. First, users never talk to Kubernetes directly. The
API creates everything, and the `RayJob` owns all of a run's resources, so deleting the `RayJob`
cleans up the Ray cluster, the submitter pod, and the code ConfigMap together. Second, Kubernetes
only holds live state while SQLite holds history. That's how queue times and cost reports stay
accurate after the pods are gone.

## My first job

Here's an actual run of the smoke test, spreading six small tasks across two worker pods.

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

When you run `rkp submit`, the CLI sends the script and the team's API key to FastAPI. The API
looks up the team from that key (it ignores any namespace passed in the request body), writes a row
to SQLite, and creates a `RayJob`. KubeRay starts a fresh Ray cluster, runs the script, and shuts
the cluster down afterward. The reconciler tracks each state change, copies the driver logs into
SQLite when the job finishes, and deletes the `RayJob` so Kubernetes removes the leftover pods.

Those 40 seconds in `PENDING` are mostly Kubernetes booting the head and worker pods in a
constrained local setup. That's the trade-off of giving every job its own isolated Ray cluster, and
you pay it once per job.

## Training, and making it survive crashes

With the plumbing working, I moved on to a real training job, fine-tuning a sentiment classifier on
Amazon reviews (around 4,000 training rows and 1,000 eval rows). Ray Train splits the work across
two workers on PyTorch's CPU `gloo` backend, with each worker pinned to one CPU thread so they
don't oversubscribe the CPU and fight over threads.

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

It hit **85.3% accuracy** on the held-out reviews, matching across three separate runs. Mid-run,
the Ray dashboard showed both workers sitting around 97% CPU.

![Ray dashboard during training with head and 2 workers](docs/screenshots/phase-9/ray-dashboard-training-nodes.jpg)

Here's where the time went in a 2m13s run.

![Where a training job's time goes](docs/diagrams/job-timing.svg)

Roughly a quarter of the wall time is just starting the Ray cluster before user code begins. In a
local setup, paying 33 seconds of start-up is fine because you get clean isolation and zero idle
RAM between jobs. On a busy production cluster with lots of short jobs, I'd switch to warm pools or
a shared cluster instead.

### Killing a worker on purpose

A training platform needs to handle pod crashes without losing everything, so recovery works at two
levels.

| Failure | Handled by | Effect |
|---|---|---|
| A worker pod dies mid-epoch | Ray Train `FailureConfig(max_failures=3)` | The worker group restarts from the last checkpoint while the job stays RUNNING |
| The whole job crashes | RayJob `backoffLimit` | A fresh cluster mounts the same storage path and resumes from the checkpoint |
| A user cancels the job | The API deletes the RayJob | Every pod is torn down and the job is marked CANCELLED |

![Fault tolerance](docs/diagrams/fault-tolerance.svg)

One detail is easy to get wrong here. At the start of a run, the script calls
`ray.train.get_checkpoint()` and restores the **model weights, optimizer state, learning-rate
schedule, and epoch counter** together. If you only load the weights, the learning rate resets and
finished epochs run over again.

To verify it for real, I wrote a small chaos script that waits until the epoch-1 checkpoint appears
on disk, then force-deletes a worker pod during epoch 2. In the recorded run, rank 1 hit a `gloo`
connection reset, Ray Train logged `Error count: 1 (max allowed: 3)`, restarted the workers from
the epoch-1 checkpoint, and finished epoch 2 at **85.6% accuracy in about 2m50s** compared to
around 2m27s without a crash. Only the partial second epoch had to be redone.

## Keeping teams from stepping on each other

![Admission flow](docs/diagrams/admission-flow.svg)

Multi-tenancy splits into two parts, **isolation** and **fairness**.

Isolation happens in the API. Every call is scoped to the namespace mapped to the caller's API key,
so `team-b` immediately gets a `403` if it tries to inspect, pull logs from, or cancel a `team-a`
job. Inside Kubernetes, RBAC restricts the API's ServiceAccount to Ray resources in `team-*`
namespaces only, which the test suite checks with `kubectl auth can-i`.

Fairness took more thought. Each team has a quota of 2 CPUs and 4 GiB of memory. Kubernetes checks
quotas one pod at a time, which is a bad fit for Ray because a Ray job is a gang of pods (head,
workers, and submitter). If two jobs both get their head pods scheduled first and fill the quota,
neither has space left for workers and both get stuck.

So the API checks `current usage + the whole job` before creating anything in Kubernetes.

- If the whole job fits, it becomes a `RayJob` right away.
- If it doesn't fit yet, it sits as `QUEUED` in a per-team FIFO queue in SQLite. No Pending pods
  pile up in the cluster, and the reconciler admits it once room opens up.
- If a job is bigger than the team's entire quota, the API rejects it immediately with a `422`
  showing the exact numbers.
- If a serving deployment doesn't fit, the API returns a `409` instead of queueing a long-running
  service. The CLI retries that `409` briefly when a just-finished training job's pods are still
  shutting down.

![Multi-tenancy](docs/diagrams/multi-tenancy.svg)

To test this under load, I ran a noisy-neighbour script where `team-a` floods the cluster with
three back-to-back jobs while `team-b` submits one. `team-a`'s wait times grew with every job it
added (**34s, 137s, 244s**). Meanwhile, `team-b`'s wait time stayed at **34s** (the same as on an
empty cluster), and its job finished while two of `team-a`'s jobs were still queued. Flooding the
cluster only slowed down `team-a`.

## Serving, and a surprise bottleneck

![Serving and autoscaling](docs/diagrams/serving-autoscaling.svg)

Once a training job finishes, `rkp serve create` grabs its latest checkpoint and deploys it as a
Ray Serve service behind `POST /predict`, configured to autoscale between 1 and 3 replicas based on
in-flight requests.

I ran a load test ramping from 1 up to 20 concurrent clients. Replicas scaled from **1 to 3** under
traffic and dropped **back to 1** about 38 seconds after the load stopped, serving **8,948 requests
with zero errors**. Median latency went from **12 ms** at 1 client to **205 to 210 ms** at 20.

| Idle at 1 replica | Under 20 clients at 3 replicas |
|---|---|
| ![Serve at 1 replica](docs/screenshots/phase-9/ray-dashboard-serve-1-replica.jpg) | ![Serve at 3 replicas](docs/screenshots/phase-9/ray-dashboard-serve-3-replicas.jpg) |

The odd thing was throughput. It flattened out around **80 to 95 requests per second** whether 1
replica or 3 replicas were running. Adding replicas didn't increase req/s at all.

Checking CPU usage per pod explained why. Each model replica was only sitting at 27% to 36% CPU.
The bottleneck was the single Python HTTP proxy (`ray::ProxyActor`) on the 1-CPU head node, which
was pegged at **100% of a core** because `kubectl port-forward` sends every request into one pod.
Since `bert-tiny` inference only takes a few milliseconds, the HTTP proxy maxed out well before the
model did. Autoscaling still worked as expected, and a second run on another day hit the exact same
numbers. To get real throughput gains from more replicas, you'd need heavier per-request compute
(DistilBERT or request batching), multiple proxies behind a real load balancer, and a head node
with more than 1 CPU.

## Seeing everything, and sending the bill

![Observability and cost](docs/diagrams/observability-cost.svg)

To see what's actually going on inside the cluster, Prometheus scrapes the API, the Ray pods, and
`kube-state-metrics`. Grafana displays job counts, queue times, runtimes, CPU usage, Serve
replicas, and how close each team is to its quota.

Because finished `RayJob` objects get deleted, the API computes its Prometheus metrics directly
**from SQLite** on each scrape. The numbers survive API restarts and always match what `rkp list`
shows. Replaying the noisy-neighbour demo with monitoring on made the isolation easy to see, with
`team-a`'s queue time stepping from 34s to 141s to 246s while `team-b` stayed flat at 33s.

![Grafana queue time per team during the noisy-neighbour demo](docs/screenshots/phase-7/grafana-noisy-neighbour-queueing.jpg)

The SQLite registry also feeds `rkp cost`. It multiplies each job's and service's requested CPU and
memory by the time it actually held pods, using rates from a config file. Queued jobs hold nothing
and cost nothing. Here's real output after an hour of running the quickstart.

```console
TEAM        JOBS  SVCS  CPU-HOURS   GB-HOURS       COST
team-a         2     2      0.089      0.204     0.0025 USD
team-b         0     0      0.000      0.000     0.0000 USD
total                       0.089      0.204     0.0025 USD
```

## A GPU that doesn't exist

My local setup has no GPU, so to test GPU scheduling I patched the Kubernetes node to advertise one
simulated GPU (`example.com/gpu: 1`), using the same extended-resource mechanism a real NVIDIA
device plugin uses. Requesting `gpus: 1` adds a dedicated worker pod that claims it.

Even without physical hardware, Kubernetes scheduling behaves identically. Each team's quota allows
1 GPU while the node only has 1 total, so two teams have to wait on each other. While `team-a` held
the GPU, `team-b`'s GPU job sat Pending for **150 seconds**, and `rkp status` printed the scheduler
reason right in the terminal (`Insufficient example.com/gpu`). At the exact same time, a normal CPU
job from `team-b` sailed past and finished in **36 seconds**.

![Grafana simulated GPUs used vs quota during the contention demo](docs/screenshots/phase-8/grafana-gpu-contention-quota.jpg)

After that worked locally, I wanted to test whether the same platform would run on a real GPU
without rewriting anything.

## Renting a real GPU was harder than training on it

I assumed the cloud run would be straightforward. Spin up a GPU box, run the job, grab the logs,
tear it down. In practice, training took a few minutes while just getting a working GPU took over a
week.

**First came the AWS quota.** A new AWS account starts with **zero** GPU vCPUs. I requested 4 vCPUs
(enough for one `g4dn.xlarge` with an NVIDIA Tesla T4), and AWS rejected it the next day with their
standard "ramp up gradually" response. I appealed with the exact details (one instance, one short
session, same-day teardown, a $5 budget alert), and they approved it a day later.

**Building everything locally first.** While waiting on support, I wired up real GPU support. One
environment variable, `RKP_GPU=sim|nvidia`, switches the Kubernetes resource name, Ray's start
flags, and the container image. I added a CUDA image build and a `--gpu` flag to `train.py`. For
the cloud host I kept things as simple as possible, **one EC2 instance running single-node k3s**
instead of EKS. One machine means one thing to delete, no control-plane fee, and the exact same
single-node `hostPath` layout as kind. I added two safety nets on top. The instance **powers off
and terminates itself after 4 hours**, and my teardown script refuses to print "clean" if any
tagged resource is left behind.

**Thursday had zero capacity.** Quota doesn't guarantee an available machine. On Thursday morning,
every launch attempt failed with `InsufficientInstanceCapacity` for both `g4dn.xlarge` (T4) and
`g6.xlarge` (L4) across all three Frankfurt AZs. After two hours of retries I called it off. Since
nothing started, nothing was billed.

I also learned to ignore EC2's *Spot placement score*. It's supposed to score each zone from 1 to
10 for launch likelihood, and it returned **1** everywhere. For an account with no Spot history,
AWS caps that score by your Spot quota, which for GPUs was zero. It would read 1 even if plenty of
on-demand GPUs were sitting free. The only real check is trying to launch, because failed launches
cost nothing.

**Saturday worked on the first try.** I tried again Saturday morning when European demand is low.
The placement score still said 1 everywhere, yet the `g4dn.xlarge` launched immediately.

**Then the root disk ran out of space.** The first bootstrap crashed while building the CUDA image
with `no space left on device`. The AWS Deep Learning AMI already eats half of the 100 GB root
disk, and building the CUDA image needed another 30 GB. Fortunately, `g4dn.xlarge` comes with an
empty **115 GB local NVMe scratch disk**, so I bind-mounted Docker's image store onto it. The
second try failed with `content digest ... not found` because BuildKit's old cache still pointed at
the moved layers, so I updated the script to clear that cache too. The third try passed. Those
three runs took about 40 minutes total, which is a pretty accurate picture of real cloud GPU work.

### What happened on the GPU, in nine screenshots

![Bootstrap highlights](docs/screenshots/phase-8/aws-gpu-01-bootstrap.jpg)

**1. Setup.** The instance reports a **Tesla T4 with 15 GB** and a driver recent enough for CUDA
13. Docker moves onto the NVMe disk (109 GB free there versus 44 GB left on root). Kubernetes now
advertises `nvidia.com/gpu: 1`, the CUDA image builds, and both teams get quotas counted in real
GPUs.

![GPU smoke pod](docs/screenshots/phase-8/aws-gpu-02-smoke-test.jpg)

**2. The smoke test.** Before running Ray, a small throwaway pod requests one GPU and asks PyTorch
what it sees. It prints `Tesla T4 sm_75` and runs a quick GPU matmul. If the driver or wheel were
mismatched, I'd catch it in a minute instead of debugging inside a Ray job.

![The GPU as a Kubernetes resource](docs/screenshots/phase-8/aws-gpu-03-node-gpu.jpg)

**3. The GPU as a Kubernetes resource.** The node offers 4 CPUs, 16 GB of RAM, and **one GPU**, and
that GPU is taken (1 of 1) by the training job's worker pod. At the bottom, `team-a`'s quota reads
`requests.nvidia.com/gpu 1 / 1`. The quota rules built against the simulated GPU now guard real
hardware with no code changes.

![bert-tiny on the T4](docs/screenshots/phase-8/aws-gpu-04-tiny-job-t4.jpg)

**4. The same job, on the GPU.** Same `rkp submit` command, now asking for one GPU worker. The
model moves to `cuda:0`, and the two epochs finish in **2.2 and 1.5 seconds**, down from 33.8 and
35.4 seconds in my local setup. That's roughly **20x faster** per epoch, landing at 85.0% accuracy
versus 85.3% on two CPU workers.

Total job time is a bit more humbling. Submit to done took **112 seconds**, compared to 2m13s to
2m27s in the local setup. The epochs flew by, yet `bert-tiny` is so tiny that starting the cluster
and loading the model still take up most of the wall time. A GPU only really pays off once you give
it heavier work.

![nvidia-smi during training](docs/screenshots/phase-8/aws-gpu-06-nvidia-smi-training.jpg)

**5. Heavier work.** I switched to DistilBERT, which is roughly 15 times larger. `nvidia-smi` shows
the T4 at **99% utilization, drawing 63 of its 70 watts**, and using 2.3 GB of memory. The only
process on the card is `ray::RayTrainWorker` inside the Kubernetes pod.

![Ray dashboard cluster view](docs/screenshots/phase-8/aws-gpu-05-ray-dashboard-cluster.jpg)

**6. Ray's view.** The Ray dashboard shows two nodes, the head coordinating at 11% CPU and the GPU
worker at 100% CPU feeding the T4 at 99%. One oddity is that the head *also* shows 99% GPU because
both pods read metrics from the same physical card. Since k3s uses the NVIDIA runtime by default,
every pod running this image can *see* the GPU even though only the worker requested and uses it.
In production, a `RuntimeClass` hides GPUs from pods that didn't ask for one.

![Ray dashboard jobs view](docs/screenshots/phase-8/aws-gpu-07-ray-dashboard-jobs.jpg)

**7. The job itself.** Running for 1m13s with the wrapped command the platform generated.

![DistilBERT on the T4](docs/screenshots/phase-8/aws-gpu-08-distilbert-job-t4.jpg)

**8. The payoff.** One DistilBERT epoch took **43 seconds** and hit **92.5% accuracy**, more than
seven points above `bert-tiny` on the exact same 1,000 reviews. On a CPU-only local setup,
DistilBERT is way too slow to iterate on. Getting to train a bigger model in under a minute is
where the GPU actually earns its keep.

![Teardown](docs/screenshots/phase-8/aws-gpu-09-teardown-clean.jpg)

**9. Teardown.** The teardown script deletes the instance, security group, and SSH key, checks that
no tagged resources remain, and prints **clean**. I double-checked all 17 AWS regions my account
can access and confirmed nothing was left behind.

### The bill

| Metric | Local setup (2 CPU workers) | AWS g4dn.xlarge (1x T4) |
|---|---|---|
| bert-tiny, time per epoch | 33.8s / 35.4s | **2.2s / 1.5s** |
| bert-tiny, accuracy | 85.3% | 85.0% |
| bert-tiny, submit to done | 2m13s to 2m27s | 112s |
| DistilBERT, 1 epoch | not practical | **43s, 92.5%** |
| GPU during training | none | 99%, 63 W / 70 W, 2.3 GB |

The instance ran for **50.6 minutes**, and the total bill was **about $0.57**. The platform code
itself didn't need a single change. The same API, CLI, quotas, checkpoints, and reconciler ran as
written with one flag flipped to `nvidia`. Every fix during that hour was in the bootstrap script.

## The trade-offs I made on purpose

| Decision | Alternative | Why |
|---|---|---|
| **One Ray cluster per job** | One long-lived shared cluster | Clean isolation, custom sizing per job, and nothing idling, at the cost of start-up time |
| **An API in front of Kubernetes** | Give teams `kubectl` | Enforces team scoping, hides YAML, and keeps durable job history |
| **SQLite registry** | Read state from Kubernetes | Finished objects get deleted, while queue time and cost need permanent timestamps |
| **Checkpoints on a host folder** | MinIO or S3 | Equivalent on a single node and saves about 500 MB of RAM |
| **`bert-tiny` by default** | DistilBERT | Keeps every iteration under 10 minutes in a CPU-only local setup |
| **Every version pinned** | `latest` tags | Reproducible builds, enforced automatically by a test |

None of these shortcuts are free. Throwaway clusters add 30 to 40 seconds per job. Owning an API
means owning its failure modes. SQLite only allows one writer at a time. They're reasonable
trade-offs *for this local setup*, and each one has a straightforward production replacement below.

## How I know any of this is true

Every number in this post comes from an automated test or a recorded run.

![Testing layers](docs/diagrams/testing-pyramid.svg)

The repo has **112 unit tests** that run without a cluster, plus **17 end-to-end tests** that run
against the live kind cluster in about 17 minutes, covering the worker-kill chaos test, the
noisy-neighbour demo, and RBAC checks. GitHub Actions runs the fast checks on every push. The one
thing I deliberately left out of automated assertions is latency. Hard millisecond limits on a busy
local machine end up testing whatever else is running on the machine instead of the platform.

## What broke along the way

A few bugs only showed up once everything was actually running together.

**1. Quota freed a few seconds too early.** Originally, the API released a job's quota the moment
it deleted the `RayJob`. Kubernetes keeps counting those pods until they finish terminating a few
seconds later. So the API admitted the next job slightly too soon and Kubernetes refused its pods
with `exceeded quota`. On Grafana, you could watch memory bump right into the 4 GiB line.

![The quota hand-over gap, and the fix](docs/diagrams/quota-handover.svg)

I fixed it by making the API also count still-terminating pods using the same rule Kubernetes uses
internally, and added a test that checks zero `exceeded quota` events occur.

**2. A 512Mi worker silently hung forever.** Ray's own background processes use around 0.45 GB per
worker before any user code runs. With a 512Mi limit, Ray's memory monitor kept killing my task,
retrying it, and killing it again in a loop. The job stayed `RUNNING` indefinitely with no crash
and no alert. Measuring the framework's baseline per-process memory first would have saved me that
hour.

**3. You can't turn off every unused process.** Dropping the autoscaler monitor saved 115 MB per
head. Next I tried turning off the unused Ray Client server (~112 MB), but setting its port to 0
crashes the head because Ray rejects port 0. Some fixed overhead just stays.

**4. Patching a node isn't instant.** After patching the simulated GPU onto the node, Kubernetes
took 10 to 30 seconds before `allocatable` actually showed it, so jobs submitted right away saw
zero GPUs. The setup script now waits until the GPU appears in `allocatable`.

**5. The obvious Prometheus metric undercounted.** Summing Ray Serve's "healthy replica" metric
reported fewer replicas than were actually running because short-lived replicas showed up as
separate series scraped at different times. Switching the dashboard to the autoscaler's target
replica count gave the real number.

## What I'd change for production

Every local shortcut has an obvious production successor.

- S3 or GCS for checkpoints, since a host folder only works on a single node.
- SSO (OIDC) instead of static API keys, so teams map to real user identities.
- Postgres instead of SQLite once the API runs more than one replica.
- A watch-based controller instead of polling every 5 seconds to scale to thousands of jobs.
- Kueue for fair sharing and preemption instead of my custom FIFO queue.
- Separate CPU and GPU node pools with taints and a `RuntimeClass`. Running on a real GPU is
  already proven on single-node k3s, so what's left is multi-node scheduling.

## What I took away

- **You don't need a giant cluster to learn cluster engineering.** Having a tight hardware budget
  actually helped. It exposed problems (the quota race, the hanging worker, and the proxy
  bottleneck) that a roomy cluster would have quietly hidden.
- **Measure, don't guess.** Page cache, framework overhead, and misleading metrics all looked
  perfectly fine until I actually measured them.
- **On a real GPU, the GPU is the easy part.** Quotas, capacity, disks, and drivers ate far more
  time than the training itself. Faking the GPU locally first meant the platform just worked the
  moment real hardware showed up.

The whole project is open source, including the architecture notes, build plan, all nine recorded
demos, and a quickstart that trains, serves, and prices a model in about six minutes at
**[github.com/Ridzzz0Alam/ray_on_kubernetes](https://github.com/Ridzzz0Alam/ray_on_kubernetes)**.
