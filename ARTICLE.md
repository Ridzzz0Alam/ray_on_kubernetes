# Building a Self-Service ML Platform on Kubernetes with Ray in a Local Setup

> A hands-on case study of a working machine learning platform. Every phase is built, and every
> local number in this article was measured on the same CPU-only local setup.

---

Can you build a real, multi-team machine learning platform on Kubernetes using nothing more than a
CPU-only local setup with a strict resource budget and no GPU?

Most people assume you need a big cloud cluster before you can practice real ML infrastructure. I
wanted to test that assumption. I wanted distributed PyTorch training that survives crashing
workers, model serving that scales up under traffic, strict isolation between teams, live Grafana
dashboards, and per-team cost tracking. And I wanted the whole thing to run comfortably in a local
setup, then prove it could move to a real cloud GPU without changing the platform code.

The result is a small **self-service ML platform**. A team hands over a Python script and a few
resource numbers through a simple command (`rkp submit ...`). The platform takes over from there.
It spins up a dedicated Ray cluster on Kubernetes in that team's namespace, saves checkpoints every
epoch so crashes do not wipe out progress, retries failures automatically, and scales inference up
and down as traffic arrives.

Under the hood, the stack uses kind, KubeRay, Ray Train, Ray Serve, PyTorch, FastAPI, SQLite,
Prometheus, Grafana, uv, and GitHub Actions. Four core ideas hold it together. Each job gets its
own temporary Ray cluster. Each team lives in its own namespace with hard resource quotas. Training
always restores from checkpoints first. Metrics and billing come from a durable job registry rather
than temporary Kubernetes objects.

The catch is tight hardware. Everything has to fit inside roughly 3 CPUs and 7 GiB of RAM. It just
barely does. Training peaks at 6.9 GiB, and turning monitoring on during training pushes it to 7.01
GiB. That tiny margin forced every design choice in this story and exposed several bugs that big
clusters usually hide.

---

## The problem

When multiple ML teams share a Kubernetes cluster, they almost always run into the same four walls.

1. **Friction.** Running distributed training forces researchers to write Kubernetes YAML and learn
   Ray internals before they can run a single experiment.
2. **Fragility.** A single crashed or preempted worker can throw away hours of training with no
   automatic recovery.
3. **Noisy neighbours.** One team launches a huge hyperparameter sweep, eats all the cluster
   capacity, and leaves everyone else waiting.
4. **Opacity.** Nobody can answer simple questions after the fact, like how long jobs waited in
   line, how many resources a team used, or what it all cost.

The goal of this project is simple. Build a platform that takes scheduling, crash recovery, team
isolation, and visibility off the ML engineer's plate, and prove with real tests and measured
numbers that it actually works.

## Goals and constraints

| Goal | How it is met |
|---|---|
| Self-service submission | FastAPI service plus a Python SDK and CLI so users never touch Kubernetes YAML |
| Distributed training | Ray Train `TorchTrainer` running across multiple workers |
| Survive failures | Per-epoch checkpoints, worker-level retries, and job-level retries |
| Fair multi-tenancy | One Kubernetes namespace and `ResourceQuota` per team |
| Elastic inference | Ray Serve autoscaling based on in-flight requests |
| Visibility and cost | Prometheus metrics, a Grafana dashboard, and a per-team cost report |
| GPU awareness | Simulated GPU scheduling locally, plus a real cloud GPU run on AWS |

The biggest constraint is the local setup itself, a CPU-only machine with no GPU and a strict target
budget of roughly 3 CPUs and 7 GiB of RAM. That single reality shaped almost every choice in the
build.

- **A single-node kind cluster.** There are no extra worker nodes to eat memory or complicate local
  setup.
- **One Ray cluster at a time.** The local setup runs either training or serving, never both
  together, unless a specific demo tests multi-tenancy with tiny clusters.
- **A tiny default model.** Training uses `prajjwal1/bert-tiny` (about 4 million parameters) so a
  full run finishes in a couple of minutes instead of hours. DistilBERT is included as an opt-in
  profile.
- **A minimal monitoring stack.** Prometheus and Grafana idle at around 0.3 GB and can be switched
  off before heavy training runs.
- **Trimming hidden framework overhead.** Even Ray's background processes were audited. Starting Ray
  head nodes with `--no-monitor` turns off an unused autoscaler process and saves about 115 MB per
  head. Even then, a tiny job's head node still needs about 1.4 GB as a baseline.

Measured honestly without kernel page cache, peak memory reached 6.9 GiB during training, 7.01 GiB
with monitoring turned on, and 6.84 GiB during the full end-to-end test suite (which briefly runs
three small clusters at once in the GPU test). The target budget was 7 GiB.

![Memory budget breakdown](docs/diagrams/memory-budget.svg)

That breakdown reveals something surprising. The Ray head node is the single biggest memory consumer
on the machine, heavier than both training workers combined. Even when no training runs on the head,
it still holds the driver process, Ray's Global Control Store, the dashboard, and its background
agents. That is a fixed tax you pay for every Ray cluster. In a tight local setup, spinning up a
second job is not just loading one more model. It means paying another 1.4 to 2.8 GiB just for a
second head node.

Measuring memory accurately also took care. Raw container memory numbers (like `docker stats`)
include the Linux kernel's file cache, which grows whenever a job reads a dataset and can be freed
at any time. Including it makes memory pressure look 0.3 to 0.4 GB worse than it really is. Every
memory number in this article reads `memory.current - active_file - inactive_file` straight from the
node's cgroup, measuring only the memory that truly cannot be reclaimed.

## Architecture

![System architecture](docs/diagrams/architecture.svg)

The platform is made of small, focused pieces, each with a single responsibility.

- **`rkp` CLI and SDK.** A thin HTTP client that lets users run `submit`, `status`, `logs`,
  `cancel`, `list`, `cost`, and `serve` commands from the terminal or Python.
- **`platform_api` (FastAPI).** Turns a caller's API key into a team and Kubernetes namespace,
  validates the requested job settings, builds Ray custom resources, packages user code into a
  ConfigMap, and exposes `/metrics` and `/cost`.
- **Admission controller.** Checks every new job or service against the team's `ResourceQuota`
  *before* creating anything in Kubernetes. If a job does not fit yet, it waits in a per-team queue
  instead of spawning stuck Pending pods. If a serving deployment does not fit, the API returns an
  HTTP 409 right away.
- **Job registry (SQLite).** Keeps a permanent record of every job, its timestamps, and its logs
  long after the temporary Kubernetes resources are deleted. This is what powers queue-time and cost
  metrics.
- **Reconciler.** A background loop that runs every 5 seconds. It syncs live RayJob state into
  SQLite, copies driver logs when a job finishes, deletes completed RayJobs, and admits the next
  waiting job from the queue.
- **KubeRay operator.** Watches `RayJob` and `RayService` objects in Kubernetes, creates the Ray
  head and worker pods, and cleans them up afterward.
- **Team namespaces.** Each team gets its own Kubernetes namespace (`team-a`, `team-b`) protected by
  a `ResourceQuota` (CPU, memory, and GPU limits) and a `LimitRange`.
- **`/shared` hostPath.** A shared folder on the node that holds cached datasets and training
  checkpoints so they survive pod restarts.
- **Prometheus and Grafana.** An optional monitoring stack that collects metrics from Ray, the API,
  and Kubernetes quotas.

Two design choices make the whole architecture clean. First, users never talk to Kubernetes
directly. The API creates everything, and the `RayJob` is the root owner of every resource tied to a
run. The code ConfigMap has an owner reference pointing to its `RayJob`, and KubeRay owns the
RayCluster and submitter pod. When the reconciler deletes a finished `RayJob`, Kubernetes garbage
collection sweeps away everything underneath it automatically. Second, nothing permanent lives in
Kubernetes. Custom resources hold live working state, while SQLite holds history. That separation is
what lets the platform keep accurate queue times and billing reports even after every pod is gone.

## How a job flows

To see the platform in action, here is a real run of a simple smoke test that runs six tiny tasks
across two worker pods.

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
hello from rkp
$ rkp cancel <id>          # deletes the RayJob and sets state to CANCELLED
$ rkp status <id> -t team-b
error: HTTP 403: job <id> belongs to another team
```

![Job lifecycle](docs/diagrams/job-lifecycle.svg)

Here is what happens behind the scenes from start to finish.

1. The CLI sends your script and resource settings to `POST /jobs` along with the team's API key.
2. The API looks up the key to find the team and namespace. It **never** reads the namespace from
   the request body, so no one can sneak jobs into another team's space. It validates the spec and
   saves a `SUBMITTED` row in SQLite.
3. The API creates a `RayJob` in the team's namespace. KubeRay boots a fresh RayCluster (head plus
   workers), runs the script, and shuts the cluster down when finished (`shutdownAfterJobFinishes`).
4. The reconciler records every state transition. Queue time is calculated as
   `started_at - submitted_at` using Ray's own start timestamp rather than when the 5-second poll
   happened to notice, keeping wait times accurate even for short jobs.
5. Once the job finishes, the reconciler copies the driver logs into SQLite and deletes the
   `RayJob`. Kubernetes owner references automatically remove the cluster, submitter pod, and code
   ConfigMap.

Notice that the job spent about 40 seconds in `PENDING`. Almost all of that time is Kubernetes
starting the head and worker pods in a resource-constrained local setup. That start-up wait is the
price of giving every job its own isolated Ray cluster, and you pay it once per job rather than once
per epoch.

## Distributed training and fault tolerance

Next comes a real ML workload, fine-tuning a sentiment classifier on an Amazon reviews dataset
(about 4,000 training examples and 1,000 evaluation examples). Ray Train's `TorchTrainer` splits the
work across two workers using PyTorch's CPU `gloo` backend. Each worker runs
`torch.set_num_threads(1)` so the two workers do not oversubscribe the CPU and fight over threads.

```console
$ make data      # once, downloads and tokenizes data so training pods never hit the network
$ rkp submit --team team-a workloads/train --script train.py -- --profile tiny --epochs 2
[    0s] SUBMITTED
[    6s] PENDING
[   40s] RUNNING
[  146s] SUCCEEDED  (Job finished successfully.)
$ rkp logs <id> | grep 'rank 0'
[rank 0] {'epoch': 1, 'train_loss': 0.5165, 'eval_loss': 0.3447, 'eval_accuracy': 0.851, 'epoch_seconds': 35.8}
[rank 0] {'epoch': 2, 'train_loss': 0.2303, 'eval_loss': 0.3455, 'eval_accuracy': 0.853, 'epoch_seconds': 35.7}
```

![Ray dashboard during training with head and 2 workers](docs/screenshots/phase-9/ray-dashboard-training-nodes.jpg)

Looking at the Ray dashboard mid-run, both workers sit right at 97% CPU while the head coordinates
the driver. Two workers, fully saturated, and zero wasted capacity.

Breaking down a 2-minute-13-second run from registry timestamps and epoch logs shows exactly where
the wall-clock time goes.

![Where a training job's time goes](docs/diagrams/job-timing.svg)

Roughly a quarter of the job goes to starting the Ray cluster before user code even begins. That is
the classic trade-off of ephemeral clusters. In a local setup, paying 33 seconds of start-up buys
total team isolation and zero idle memory between runs. On a busy production cluster full of short
jobs, you would likely add warm pools or a shared cluster with per-team Ray namespaces.

Real training jobs also need to survive crashes. The platform handles failures at two levels.

| Failure | Handled by | Effect |
|---|---|---|
| A worker pod dies mid-epoch | Ray Train `FailureConfig(max_failures=3)` | The worker group restarts, training resumes from the last checkpoint, and the job stays RUNNING |
| The whole job crashes | RayJob `backoffLimit` | KubeRay launches a fresh cluster using the same `storage_path` and resumes from the checkpoint |
| A user cancels the job | API deletes the RayJob CR | The operator tears down every pod and marks the state CANCELLED |

![Fault tolerance](docs/diagrams/fault-tolerance.svg)

One subtle detail makes recovery work properly. At the start of every run, the training script calls
`ray.train.get_checkpoint()` and restores not only the model weights, but also the **optimizer
state, learning-rate schedule, and epoch counter**. If you only restored the weights, the learning
rate would silently reset and the job would re-run epochs it already finished. With full state
restored, a crash costs at most one partial epoch.

To prove this works rather than assuming it does, the end-to-end test suite runs a chaos test. As
soon as the epoch-1 checkpoint appears on disk, a script force-deletes one of the worker pods right
in the middle of epoch 2. In a recorded chaos run, rank 1 hit a `gloo` connection reset, Ray Train
logged `Error count: 1 (max allowed: 3)`, restarted the worker group from the epoch-1 checkpoint,
and finished epoch 2 at **85.6% accuracy in about 2m50s**, compared to roughly 2m27s with no crash.
Only the interrupted partial epoch and restart time were lost.

## Admission control and multi-tenancy

![Admission flow](docs/diagrams/admission-flow.svg)

Multi-tenancy has two separate jobs, **isolation** and **fairness**, and this platform enforces both
in the API before anything touches the cluster.

**Isolation.** Every API request is locked to the namespace of the caller's API key, so `team-b`
gets an immediate `403` if it tries to view, read logs from, or cancel a `team-a` job. When the API
runs inside Kubernetes, RBAC restricts its ServiceAccount strictly to `ray.io` resources inside
`team-*` namespaces so even a compromised API could not touch system namespaces or secrets. One
honest note about local development. In the local setup, the API runs on the host using the
developer's kubeconfig, so those RBAC boundaries are verified directly in the test suite using
`kubectl auth can-i --as` checks.

**Fairness.** Each team gets a hard `ResourceQuota` of 2 CPUs and 4 GiB of memory requests, sized so
all team quotas together never exceed what the node can provide. The interesting part is *how* the
API enforces that limit. Kubernetes normally checks quotas one pod at a time, which is dangerous for
Ray. A `RayJob` is a gang of pods (head, workers, and submitter). If two jobs both grab their head
pods first and fill the quota, neither job has room left for its workers and both deadlock.

To prevent that, the API's Admitter checks `current usage + full job request` before creating a
single Kubernetes object.

- If the whole job fits, it is admitted right away and becomes a `RayJob`.
- If it does not fit yet, it stays `QUEUED` inside SQLite in a per-team FIFO queue. Nothing is
  created in Kubernetes, so no Pending pods clutter the cluster. As soon as capacity frees up, the
  reconciler admits the oldest waiting job.
- If a job is larger than the team's entire quota, it can never fit. The API rejects it immediately
  with an HTTP `422` showing the exact numbers.
- If a team tries to start a long-running inference service while its quota is full, the API returns
  a `409` instead of queueing it. The `rkp serve create` command automatically retries transient
  `409` responses every 3 seconds for up to two minutes while a just-finished training job's pods
  are still shutting down.

Usage is counted the exact same way Kubernetes counts it, combining admitted jobs in the registry
with any pods from recently finished work that are still terminating. That closes a tricky race
condition between the API and Kubernetes, which we will unpack in the lessons learned section below.

![Multi-tenancy](docs/diagrams/multi-tenancy.svg)

To test fairness under pressure, the noisy-neighbour demo floods `team-a` with three back-to-back
jobs while `team-b` submits a single job at the same time. The results were clean. `team-a`'s queue
times grew with each job it piled on (**34s, then 137s, then 244s**), while `team-b`'s wait time
stayed flat at **34s** (identical to an empty cluster) and finished while two of `team-a`'s jobs
were still waiting in line. Flooding the cluster hurt only the noisy team. In production, the
natural upgrade here is [Kueue](https://kueue.sigs.k8s.io/) for native cluster queues, fair sharing,
and preemption.

## Inference with autoscaling

![Serving and autoscaling](docs/diagrams/serving-autoscaling.svg)

Training a model is only half the story. Teams also need an easy way to deploy it. Sending
`POST /services {"name": "sentiment", "job_id": "<training job>"}` (or running `rkp serve create`)
takes the latest checkpoint from a succeeded training job and deploys it as a `RayService` behind a
`POST /predict` endpoint.

The deployment loads the checkpoint read-only and configures Ray Serve autoscaling with
`min_replicas: 1`, `max_replicas: 3`, and `target_ongoing_requests: 2`. All replicas run inside one
fixed 2-CPU worker pod so we avoid slow pod starts in the local setup, and the service counts against
the team's quota just like any training job.

To test autoscaling, a load-testing script ramped traffic from 1 up to 20 concurrent clients and
then stopped. Replicas scaled smoothly from **1 to 3** under load and scaled **back down to 1**
about 38 seconds after traffic stopped, handling 8,948 requests with zero errors. Median (p50)
latency moved from **12 ms** at 1 client to **205 to 210 ms** at 20 clients.

Then came the most interesting surprise of the serving experiment. Total throughput flattened out at
roughly **80 to 95 requests per second** whether 1 replica or 3 replicas were running. Profiling
showed why. The replicas were not saturated at all (each used only 27% to 36% CPU). The bottleneck
was the **front door**. Because `kubectl port-forward` funnels all traffic into a single pod, Ray
Serve's single Python HTTP proxy (`ray::ProxyActor`) on the 1-CPU head sat pinned at **100% of a
core**, with the head container at 98% of its CPU limit. Because `bert-tiny` takes only a few
milliseconds per prediction, the HTTP proxy ran out of CPU before the model replicas did.

Autoscaling still did its job by spinning up replicas as in-flight requests backed up, and a second
run on another day reproduced the exact same pattern (1 to 3 and back to 1 after 40 seconds, 205 ms
p50 at 20 clients, ~94 req/s, zero errors). To make extra replicas actually multiply throughput, you
would need heavier per-request compute (like DistilBERT or `@serve.batch`), multiple HTTP proxies
behind a real load balancer instead of a port-forward, and a head node with more than 1 CPU.

| Idle at 1 replica | Under 20 clients at 3 replicas |
|---|---|
| ![Serve at 1 replica](docs/screenshots/phase-9/ray-dashboard-serve-1-replica.jpg) | ![Serve at 3 replicas](docs/screenshots/phase-9/ray-dashboard-serve-3-replicas.jpg) |

Creating a service takes 30 to 45 seconds from `POST /services` to `RUNNING`, mostly spent booting
the head and worker pods. Just like training, that start-up cost is paid once when the service
launches.

## Observability and cost

![Observability and cost](docs/diagrams/observability-cost.svg)

Without visibility, a shared platform is a black box. Prometheus scrapes three sources (the API, Ray
pods, and `kube-state-metrics`) and feeds a provisioned Grafana dashboard called `rkp platform`.

| Metric | Source | Question it answers |
|---|---|---|
| `rkp_jobs_total{team,state}` | API | How many jobs succeed or fail per team? |
| `rkp_job_queue_seconds{team}` | API (registry timestamps) | Is a team being starved? |
| `rkp_job_runtime_seconds{team}` | API | How long do jobs actually run? |
| `ray_node_cpu_utilization`, Serve QPS and replicas | Ray | Are workers busy and is autoscaling working? |
| `kube_resourcequota{namespace}` | kube-state-metrics | How close is each team to its quota? |

Because finished `RayJob` objects are deleted right after completion, the API computes its
Prometheus metrics directly from SQLite whenever Prometheus scrapes `/metrics`. That way numbers
survive API restarts and always agree with `rkp list`. Replaying the noisy-neighbour demo with
monitoring turned on makes the isolation obvious at a glance. `team-a`'s queue time climbs in clear
steps from 34s to 141s to 246s, while `team-b`'s stays completely flat at 33s.

![Grafana queue time per team during the noisy-neighbour demo](docs/screenshots/phase-7/grafana-noisy-neighbour-queueing.jpg)

**Cost tracking** is where the SQLite registry really pays off. Running `rkp cost --since 7d`
multiplies each job's and service's requested CPU and memory by the exact time it held resources
(driver start to finish for jobs, creation to deletion for services) using configurable rates in
`config/rates.yaml`. Queued jobs hold no pods and cost nothing. Here is the real output from the
recorded quickstart hour.

```console
TEAM        JOBS  SVCS  CPU-HOURS   GB-HOURS       COST
team-a         2     2      0.089      0.204     0.0025 USD
team-b         0     0      0.000      0.000     0.0000 USD
total                       0.089      0.204     0.0025 USD
```

The billing math is unit-tested directly against fixed registry rows so the numbers shown to teams
always match what the tests verify.

**GPU awareness** starts honestly in the local setup. There is no physical GPU, so the cluster
patches the node to advertise one simulated GPU (`example.com/gpu: 1`), the exact mechanism a real
NVIDIA device plugin uses. Asking for `gpus: 1` adds a dedicated `gpu-sim` worker group that claims that
resource and advertises `{"sim_gpu": 1}` inside Ray.

Even though the chip is fake, the Kubernetes scheduling behavior is 100% real. Each team's quota
allows 1 GPU while the node has only 1 total, so two teams contend for the same device. When
`team-a` held the GPU, `team-b`'s GPU job sat `PENDING` for **150 seconds** with `rkp status`
showing the exact scheduler reason (`Insufficient example.com/gpu`). Meanwhile, a regular CPU job
from `team-b` submitted at the exact same moment sailed past and finished in **36 seconds**.

![Grafana simulated GPUs used vs quota during the contention demo](docs/screenshots/phase-8/grafana-gpu-contention-quota.jpg)

## From a simulated GPU to a real one

Simulating a GPU proves the scheduling logic, but one big question still hangs in the air. Does the
exact same platform run a real GPU job without changing the code? Answering that meant renting a
real cloud GPU for an hour. Here is what actually happened, including the bumps along the way,
because most of the real-world effort turned out to be getting a GPU running at all.

**Getting permission took a week.** A new AWS account starts with a quota of **0 vCPUs** for
G-family GPU instances. A request for 4 vCPUs (just enough for one `g4dn.xlarge` with a single
NVIDIA Tesla T4) went in on 27 November and was rejected the next day with AWS's standard "ramp up
gradually" response. An appeal explaining the exact plan (one instance, one short session, same-day
teardown, guarded by a $5 budget alert) was approved on 29 November.

**Preparing everything before spending a cent.** Before launching anything in the cloud, all the
real-GPU wiring was built and tested locally. A single environment switch, `RKP_GPU=sim|nvidia`,
selects the Kubernetes resource name (`example.com/gpu` vs `nvidia.com/gpu`), how Ray starts
(`sim_gpu` vs Ray's native `GPU`), the worker group name, and the container image. `make image-gpu`
builds a CUDA variant of the runtime image (Ray's CUDA base plus PyTorch 2.15, which requires CUDA
13 and NVIDIA driver 580 or newer). Adding `--gpu` to `train.py` moves the model to CUDA and keeps
the all-reduced metrics tensor on the GPU because NCCL only reduces CUDA tensors. The local kind
test suite stayed green with the CPU path untouched.

For the cloud environment, the setup stayed deliberately simple, **one EC2 instance running
single-node k3s** instead of a managed EKS cluster. One machine means one thing to delete, no EKS
control-plane fee, no VPC plumbing, and the exact same single-node `hostPath` layout as kind. Four
scripts handle everything (`up.sh`, `bootstrap.sh`, `ssh.sh`, and `down.sh`), backed by two safety
nets. The instance **automatically powers off and terminates after 4 hours**, and `down.sh` checks
every tagged resource at the end and refuses to print `clean` if anything remains.

**Hitting zero capacity on Thursday.** Having quota does not guarantee an available GPU. On Thursday
3 December at 10:30 CET, every launch attempt in all three Frankfurt availability zones failed with
`InsufficientInstanceCapacity`, both for `g4dn.xlarge` (T4) and the `g6.xlarge` fallback (L4). After
adding multi-type retries and running a two-hour retry loop with no luck, I stopped the run. Because
no instance started, nothing was billed.

One AWS metric turned out to be a red herring. EC2's *Spot placement score* rates zones from 1 to 10
to predict launch success, and every zone showed `1`. For an account with no Spot history, AWS caps
that score by the account's Spot quota, which was 0 for GPUs. The score would always read `1` no
matter how many on-demand GPUs were free. The only real way to know is to try launching, since failed
launches are free.

**Saturday morning launched on the first try.** Weekend mornings are the quietest window for
European cloud demand. On Saturday 5 December, the placement scores still read `1` everywhere, yet
`g4dn.xlarge` launched on the very first attempt at 08:09 CET.

**Then the root disk filled up.** The first bootstrap crashed while building the CUDA image with
`no space left on device`. The Deep Learning AMI already eats about half of the 100 GB root volume,
and building the large CUDA image needed another 30 GB on top (Docker's build cache alone hit 29.8
GB). Meanwhile, a `g4dn.xlarge` comes with a **115 GB local NVMe scratch disk sitting completely
empty**. It gets wiped on shutdown, which is perfect for a one-hour test box. `bootstrap.sh` was
updated to bind-mount Docker's image store onto that NVMe disk. The second attempt failed with
`content digest ... not found` because BuildKit's old cache pointed to moved layers, so the script
now clears that cache too. The third attempt succeeded. All three attempts took about 40 minutes of
the session, which is an honest snapshot of real cloud GPU engineering where environment setup takes
longer than training.

### What the screenshots show

![Bootstrap highlights](docs/screenshots/phase-8/aws-gpu-01-bootstrap.jpg)

**Setup.** Highlights from the successful bootstrap. The driver check confirms a **Tesla T4 with 15
GB** and driver 620.70, well above the 580 minimum for CUDA 13. Docker moves to the NVMe disk (109
GB free compared to 44 GB on root). The NVIDIA device plugin advertises `allocatable nvidia.com/gpu: 1`,
the CUDA image builds with PyTorch `2.15.0+cu132`, and both team namespaces receive quotas counted
in real `nvidia.com/gpu`.

![GPU smoke pod](docs/screenshots/phase-8/aws-gpu-02-smoke-test.jpg)

**The smoke test.** Before touching Ray, a throwaway Kubernetes pod requests one GPU, runs the CUDA
image, and checks what PyTorch sees. It prints `2.15.0+cu132 CUDA 13.2 Tesla T4 sm_75`, confirms the
T4 architecture (`sm_75`) is supported by the wheel, and runs a quick matrix multiplication on the
GPU. Catching a driver or wheel mismatch here takes one minute instead of failing deep inside a Ray
job.

![The GPU as a Kubernetes resource](docs/screenshots/phase-8/aws-gpu-03-node-gpu.jpg)

**The GPU inside Kubernetes.** Captured while DistilBERT was training. The node advertises 4 CPUs,
16 GB of RAM, and **1 `nvidia.com/gpu`**. Under "Allocated resources", that GPU is 100% claimed (1
of 1) by the job's GPU worker pod. At the bottom, `team-a`'s `ResourceQuota` shows
`requests.nvidia.com/gpu 1 / 1`. The exact quota enforcement designed on a simulated GPU now guards
real hardware with zero platform code changes.

![bert-tiny on the T4](docs/screenshots/phase-8/aws-gpu-04-tiny-job-t4.jpg)

**The same `bert-tiny` job on the T4.** Submitted with the same `rkp submit` command, requesting
zero CPU workers and one GPU worker. Ray schedules `{'CPU': 1, 'GPU': 1}`, PyTorch prints
`Moving model to device: cuda:0`, and the two epochs finish in **2.2s and 1.5s**, down from 33.8s
and 35.4s in the local setup's CPU run. Accuracy lands at 85.0% versus 85.3% on CPU (same model
and dataset, one worker instead of two).

Look closely at the end-to-end time, though. Submit to `SUCCEEDED` took **112 seconds**, compared to
2m13s to 2m27s in the local setup. Even though each epoch ran roughly 20 times faster, `bert-tiny` is
so small that cluster startup, driver launch, and model loading still dominate total wall time. A GPU
only earns its keep when you give it real work to chew on, which brings us to the second job.

![nvidia-smi during training](docs/screenshots/phase-8/aws-gpu-06-nvidia-smi-training.jpg)

**`nvidia-smi` during DistilBERT.** DistilBERT has roughly 15 times as many parameters as
`bert-tiny`, enough to push the T4 hard at **99% utilization, 63 W out of 70 W**, and 2.3 GB of its
15 GB VRAM. The only GPU process is `ray::RayTrainWorker` running inside the Kubernetes pod, visible
directly from the host because containers share the host GPU driver.

![Ray dashboard cluster view](docs/screenshots/phase-8/aws-gpu-05-ray-dashboard-cluster.jpg)

**Ray dashboard cluster view.** Opened through an SSH tunnel, the Ray cluster shows two nodes, the
head (handling coordination at 11% CPU) and the GPU worker (100% CPU feeding the GPU at 99% with
2.69 GB VRAM used). One visual quirk is worth noting. The head node also displays 99% GPU usage
because both pods read the same physical T4. Because k3s uses the NVIDIA runtime by default and the
CUDA image exposes GPU environment variables, every pod can *see* the device even though only the
worker *requests* `nvidia.com/gpu: 1` and runs work on it. In production, a Kubernetes
`RuntimeClass` keeps non-GPU pods from seeing GPUs at all.

![Ray dashboard jobs view](docs/screenshots/phase-8/aws-gpu-07-ray-dashboard-jobs.jpg)

**Ray dashboard jobs view.** Shows the live job running for 1m13s with the exact platform-generated
command (`env -C /home/ray/rkp-code python train.py --gpu ...`), using the `env -C` wrapper built in
Phase 2 to avoid KubeRay's shell-parsing quirks.

![DistilBERT on the T4](docs/screenshots/phase-8/aws-gpu-08-distilbert-job-t4.jpg)

**DistilBERT finishes in 43 seconds.** One epoch hit **92.5% accuracy** and finished in 156 seconds
end-to-end. In a CPU-only local setup, DistilBERT is too slow for fast iteration. Jumping from
85.3% to 92.5% accuracy on the exact same 1,000 held-out reviews shows the real value of a GPU. It
is not just about shaving seconds off a tiny model. It makes stronger models practical.

![Teardown](docs/screenshots/phase-8/aws-gpu-09-teardown-clean.jpg)

**Clean teardown.** `down.sh` terminated the instance, removed the security group and key pair, and
verified that zero tagged instances, volumes, security groups, or keys remained before printing
`clean`. A separate check across all 17 enabled AWS regions confirmed nothing was left behind.

### The result and the bill

| Metric | Local setup (kind, 2 CPU workers) | AWS g4dn.xlarge (k3s, 1x T4) |
|---|---|---|
| bert-tiny, time per epoch | 33.8s / 35.4s | **2.2s / 1.5s** |
| bert-tiny, accuracy | 85.3% | 85.0% |
| bert-tiny, submit to SUCCEEDED | 2m13s to 2m27s | 112s |
| DistilBERT, 1 epoch | not practical | **43s, 92.5%** |
| GPU during training | none | 99%, 63 W / 70 W, 2.3 GB |

The entire cloud session lasted **50.6 minutes** and cost **about $0.57** ($0.658/hour for the
instance plus pennies for disk and public IPv4). The platform itself needed zero code changes. The
exact same API, CLI, quotas, checkpoints, and reconciler ran as-is with `RKP_GPU=nvidia`. The only
fixes needed during the session were disk and build-cache tweaks in the bootstrap script.

## Key decisions and trade-offs

| Decision | Alternative | Why |
|---|---|---|
| **One RayCluster per job** (`RayJob`) | One long-lived shared Ray cluster | Clean team isolation, custom sizing per job, and nothing idling, at the cost of cluster start-up per job |
| **API in front of K8s** | Give teams direct `kubectl` access | Enforces team scoping, hides Kubernetes YAML, and keeps job history |
| **SQLite registry** | Read state from Kubernetes objects only | Finished resources get deleted, while queue time and cost need permanent timestamps |
| **hostPath checkpoints** | MinIO or S3 | Equivalent on a single node and saves ~500 MB of RAM, whereas production would use S3 or GCS |
| **`bert-tiny` default** | DistilBERT | Keeps platform iteration under 10 minutes in a CPU-only local setup while proving the same mechanics |
| **Pinned everything** | Floating `latest` tags | Guarantees reproducible builds, enforced by a test that fails on any unpinned version |

None of these choices are free. Ephemeral clusters add 30 to 40 seconds of start-up overhead to
every job. Putting a custom API in front of Kubernetes means the platform team owns every failure
mode of that API. SQLite allows only one writer at a time. Each choice makes sense for this hardware
and scope, and the production section at the end names the exact replacement for each one.

## Testing and verification

Every number in this article comes from an automated test or a recorded run. The test suite is
arranged in layers so fast checks run on every commit and heavy cluster tests run locally where
needed.

![Testing layers](docs/diagrams/testing-pyramid.svg)

| Layer | What it tests | Where | Status |
|---|---|---|---|
| Static | ruff lint and format, shellcheck | `make lint`, CI | ✅ |
| Config guard | Every dependency version pinned, node image pinned by digest | `tests/test_versions.py` | ✅ |
| Unit | `JobSpec` to `RayJob` manifest, auth, team scoping, reconciler, CLI (fake K8s client) | `make test` | ✅ |
| Integration | Submit, status, logs, and cancel against live kind cluster | `make test-k8s` | ✅ |
| Chaos | Kill a worker mid-epoch and assert checkpoint resume | `scripts/chaos_kill_worker.sh`, run by `make test-k8s` | ✅ |
| Tenancy | Noisy neighbour isolation plus RBAC `can-i` checks | `scripts/noisy_neighbour.sh`, `make test-k8s` | ✅ |
| Load | Serve autoscaling from 1 to 3 replicas under ramped traffic | `scripts/load_test.py` (demo), plus serve deploy/predict/delete in `make test-k8s` | ✅ |

In total, there are 112 unit tests that run without a cluster and 17 end-to-end tests that run
against kind in about 17 minutes. GitHub Actions runs the static, config guard, and unit layers on
every push, while the full cluster suite runs locally because spinning up Ray inside kind exceeds
standard CI runner comfort limits. One thing intentionally left out of automated assertions is
hard latency thresholds. Asserting fixed millisecond limits on a busy local machine would test the
machine rather than the platform.

## Results

All local numbers below were measured on the CPU-only local setup (single-node kind, no GPU,
`bert-tiny`). The real GPU row comes from the AWS `g4dn.xlarge` session
([recorded run](docs/demos/cloud-gpu.md#recorded-run-2026-12-05)).

| Area | Measure | Result |
|---|---|---|
| Training | `tiny`, 2 workers, 2 epochs | ~35s per epoch, submit to SUCCEEDED in 2m13s to 2m27s |
| Training | Eval accuracy (1k held-out reviews) | **85.3%**, identical across 3 runs |
| Real GPU (AWS T4, k3s) | `tiny` with 1 GPU worker, then DistilBERT for 1 epoch | `tiny` took 2.2s / 1.5s per epoch (85.0%). DistilBERT took 43s at 99% GPU (**92.5%**). 50.6 min total, ~$0.57 |
| Fault tolerance | Worker pod killed mid-epoch | Resumed from epoch-1 checkpoint, losing only the partial epoch (85.6% in ~2m50s) |
| Fault tolerance | Always-failing job with `retries: 2` | FAILED after 3 attempts with zero pods left |
| Fault tolerance | Cancel during training | CANCELLED with all pods gone |
| Multi-tenancy | `team-b` queue time while `team-a` floods quota | **34s** (same as idle), while `team-a` backed up 34s to 137s to 244s |
| Multi-tenancy | Job bigger than a team's total quota | Rejected with HTTP 422 showing the numbers, nothing created |
| GPU (simulated) | `team-b` GPU job while `team-a` holds the only GPU | Pending **150s**, while `team-b`'s CPU job finished in 36s |
| Serving | `rkp serve create` to RUNNING | 30 to 45s |
| Serving | Replicas under a 1 to 20 client ramp | Scaled 1 to 3 and back to 1 in 38 to 40s with 0 errors |
| Serving | Latency and throughput | p50 12 ms (1 client) to 205 to 210 ms (20 clients), ~90 to 94 req/s |
| Cost | `rkp cost` | CPU-hours, GB-hours, and USD per team from pod requests times duration, unit-tested |
| Footprint | Peak node RAM (without page cache) | 6.9 GiB training, 7.01 GiB with monitoring, 6.84 GiB for full e2e suite (budget ~7 GiB) |
| Getting started | Cluster up, train, serve, predict, and cost report | ~6 minutes after the one-time image build |
| Tests | Unit and end-to-end | 112 unit tests plus 17 end-to-end tests in ~17 min |

## Running it yourself

**Prerequisites.** You need Linux or macOS, Docker, [uv](https://docs.astral.sh/uv/), and about 8 GB
of free RAM.

Start with the one-time setup. Building the image is the slowest step, and `make data` is the only
step that downloads from the internet.

```bash
git clone git@github.com:Ridzzz0Alam/ray_on_kubernetes.git && cd ray_on_kubernetes
make tools sync   # installs pinned kind, kubectl, and helm to ~/.local/bin, plus Python 3.12 env
make image        # builds the Ray runtime image with CPU PyTorch baked in
make data         # downloads and tokenizes the dataset + bert-tiny into .shared/data
```

Next, bring up the cluster, KubeRay operator, namespaces, quotas, and local API (3m07s measured).

```bash
make up teams keys   # generates dev API keys for team-a and team-b in config/ (git-ignored)
make api             # starts platform API on 127.0.0.1:8000 (leave running and open a second terminal)
```

Now train a model, serve its checkpoint, send a prediction request, check the bill, and tear down
(176s measured).

```bash
JOB=$(uv run rkp submit -t team-a workloads/train --script train.py -- --profile tiny --epochs 1)
uv run rkp logs $JOB -t team-a | grep -F '[rank 0] {' | tail -1
uv run rkp serve create sentiment $JOB -t team-a
kubectl --context kind-rkp -n team-a port-forward svc/rkp-svc-sentiment-serve-svc 8001:8000 &
curl -s localhost:8001/predict -d '{"text": "Great product, works perfectly."}'
uv run rkp cost --since 1h
uv run rkp serve delete sentiment -t team-a
make down            # deletes the cluster (stop make api with Ctrl-C)
```

At the end, the prediction endpoint returns something like this.

```console
{"predictions":[{"label":"positive","score":0.9262}],"checkpoint":"checkpoint_2026-11-27_10-08-24.977867"}
```

Every component version is strictly pinned, including kind v0.33.0 (Kubernetes v1.37.0), kubectl
v1.37.2, Helm v4.3.1, KubeRay 1.7.2, and Ray 2.59.0 (Python 3.12). A test fails automatically if any
version floats. You can browse all nine recorded demos with raw output here,
[cluster + hello RayJob](docs/demos/cluster-hello.md), [API + CLI](docs/demos/api-sdk.md),
[training](docs/demos/training.md), [checkpoint/resume/retry/cancel](docs/demos/lifecycle.md),
[serving](docs/demos/serving.md), [multi-tenancy](docs/demos/multi-tenancy.md),
[observability](docs/demos/observability.md), [GPU awareness](docs/demos/gpu-awareness.md), and
[real cloud GPU](docs/demos/cloud-gpu.md).

## Lessons learned from what broke

Clean results tables hide the bugs that bit along the way. These five lessons are worth knowing if
you build anything similar.

**1. Two sources of truth for quota disagree for a few seconds.** At first, the Admitter freed a
job's quota the instant the reconciler deleted its `RayJob`. Kubernetes disagreed. The job's pods
still needed a few seconds to terminate, and `ResourceQuota` kept counting them until they were
truly gone. As a result, the API admitted the next job too early and Kubernetes rejected its pods
with `exceeded quota` events (`used: requests.memory=4040Mi, limited: 4Gi`). On Grafana, memory
usage visibly bumped right into the 4 GiB ceiling.

![The quota hand-over gap, and the fix](docs/diagrams/quota-handover.svg)

The fix was to stop assuming the API knows better than the cluster. The Admitter now adds the
requests of any still-terminating pods from finished jobs or deleted services, using the exact same
rule Kubernetes uses internally (a pod stops counting once it has Succeeded, Failed, or passed its
deletion grace period). The noisy-neighbour end-to-end test now explicitly checks that zero
`exceeded quota` events appear. Without the fix it fails, and with it it passes. The one visible
side effect is the brief HTTP `409` ("retry in a few seconds") that `rkp serve create` handles
automatically.

**2. A worker that is slightly too small does not crash, it hangs.** A Ray worker's own background
processes (raylet and agents) consume about 0.45 GB before a single line of user code runs. When I
tried a 512Mi worker limit, Ray's memory monitor kept killing the user task for memory pressure,
retrying it, and killing it again in an endless loop. The job stayed `RUNNING` forever with no
crash and no alert. Task-running workers now require at least 640Mi. On a tight memory budget,
always measure a framework's baseline per-process footprint before picking pod limits.

**3. Not every unused process can be turned off.** Passing `--no-monitor` to Ray heads saved about
115 MB per cluster because the autoscaler monitor does nothing with fixed-size worker groups. The
next obvious target was the unused Ray Client server (~112 MB), but passing
`--ray-client-server-port=0` crashes the head because Ray only accepts ports between 1024 and 65535.
Some fixed overhead simply comes with the framework.

**4. Patching a node's capacity does not take effect immediately.** Adding the simulated GPU patches
the node's status capacity, just like a device plugin. However, `allocatable` only updates on the
kubelet's next sync 10 to 30 seconds later, so any pod scheduled right away sees zero GPUs.
`make gpu-sim` now waits until `allocatable` actually reports the GPU before returning.

**5. The obvious Prometheus metric can mislead you.** Summing
`ray_serve_deployment_replica_healthy` undercounted live replicas because short-lived replicas
created separate time series scraped at slightly different moments. Switching the Grafana panel to
`ray_serve_autoscaling_target_replicas` gave the true count immediately. Likewise, deriving queue
time from Ray's own job timestamps instead of the reconciler's 5-second poll loop kept short jobs
accurate.

## What production would change

Every shortcut taken for the local setup is intentional and has a clear production replacement.

- **S3 or GCS checkpoints.** A `hostPath` directory only behaves like shared storage on a single
  node and would break silently across multiple nodes.
- **OIDC instead of API keys.** Real engineering teams need real user identities tied to SSO groups
  rather than static YAML keys.
- **Postgres instead of SQLite.** One writer works fine for a single API process, not for a
  replicated production service.
- **A watch-based controller instead of a 5-second polling loop.** Polling is easy to reason about
  at small scale, while Kubernetes informers and watches scale cleanly to thousands of jobs.
- **Kueue for fair sharing and preemption.** The custom FIFO queue proves the core admission idea,
  whereas Kueue brings mature cluster-wide fairness policies and workload preemption.
- **Dedicated CPU, GPU, and spot node pools on managed Kubernetes.** The scheduling, per-team GPU
  quotas, and pending-reason surfacing already carry over. Swapping simulated GPUs for real ones is
  already proven on single-node k3s (`nvidia.com/gpu`, Ray's `GPU`, and the CUDA image). What
  remains for production is separate node pools, taints so CPU pods stay off GPU machines, and a
  `RuntimeClass` so non-GPU pods cannot see GPU hardware.

Making those trade-offs explicit instead of hiding them is the whole point of the exercise.

---

The full architecture notes, build plan, decision log, session log, and all nine recorded demos live
right alongside the source code, complete with a quickstart that trains, serves, and prices a model
in about six minutes.
