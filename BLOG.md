# I Built a Multi-Team ML Platform on a 2-Core Laptop, Then Rented a GPU for 57 Cents

*How far can you push Kubernetes, Ray, and PyTorch on an old laptop with no GPU, and what happens
when you move the exact same platform onto a real NVIDIA T4?*

---

Most people in ML infrastructure share one quiet assumption. If you want to practice real platform
engineering (distributed training, autoscaled serving, and multiple teams sharing a cluster), you
need a big cloud cluster first. A cloud bill, several servers, and ideally a few GPUs.

I wanted to put that assumption to the test.

My daily machine is an aging laptop with an Intel i7-7500U, **2 cores, 4 threads, 15 GB of RAM, and
no GPU at all**. On that tiny box, I set out to build a small but genuine self-service ML platform
from scratch. I wanted it to handle five real-world jobs.

- Distributed PyTorch training that **survives crashing workers** without losing progress.
- Model serving that **scales up under traffic** and scales back down when traffic stops.
- **Strict isolation** between teams so one team can never starve another.
- Live **Grafana dashboards** and an automatic **per-team cost report**.
- Proof at the end that the exact same platform runs on a **real cloud GPU** with zero code changes.

This is the story of building it, the real numbers it produced, and the unexpected bugs that broke
along the way. Here is the spoiler up front. Everything fit on the laptop with almost no room to
spare, and the real cloud GPU run cost me just 57 cents.

## Hand over a script, get a running job

Whenever multiple ML teams share a Kubernetes cluster, the same four headaches always show up.

1. **Friction.** Running distributed training forces engineers to write Kubernetes YAML and learn
   Ray internals before they can run a single experiment.
2. **Fragility.** One crashed or preempted worker can wipe out hours of training.
3. **Noisy neighbours.** One team launches a huge hyperparameter sweep, eats all the capacity, and
   leaves everyone else stuck waiting.
4. **Opacity.** Nobody can answer basic questions afterward, like how long jobs waited, how much
   compute a team used, or what it cost.

So the promise of my platform is simple. A team hands over a Python script and a few resource
numbers in a single command.

```console
$ rkp submit --team team-a workloads/train --script train.py -- --profile tiny --epochs 2
```

From that moment on, the platform handles everything else. It spins up a dedicated Ray cluster on
Kubernetes inside that team's namespace, saves checkpoints every epoch, retries failures
automatically, and later serves the trained model behind an autoscaling endpoint. Under the hood,
the stack brings together kind, KubeRay, Ray Train, Ray Serve, PyTorch, FastAPI, SQLite,
Prometheus, Grafana, uv, and GitHub Actions.

## Fitting everything into 7 GiB

To keep my laptop usable while the cluster ran, the whole stack had to fit inside roughly **3 CPUs
and 7 GiB of RAM**. That single constraint shaped every choice I made.

- **One Kubernetes node.** I used a single-node kind cluster with no extra worker nodes.
- **One Ray cluster at a time.** The laptop runs training *or* serving, never both together, unless
  a specific demo tests multi-tenancy with tiny jobs.
- **A tiny default model.** I chose `prajjwal1/bert-tiny` (about 4 million parameters) so a full
  training run takes minutes instead of hours. DistilBERT is included too, just as an opt-in option.
- **Minimal monitoring.** Prometheus and Grafana idle at around 0.3 GB and get switched off before
  heavy training runs.
- **Hunting hidden overhead.** I even started Ray head nodes with `--no-monitor` to turn off an
  unused autoscaler process, saving about 115 MB per cluster.

In the end, training peaked at **6.9 GiB**. Turning monitoring on during training pushed it to
**7.01 GiB**, which is why monitoring stays off during training runs. Here is where all that memory
actually goes.

![Memory budget breakdown](docs/diagrams/memory-budget.svg)

The biggest surprise was the **Ray head node**. Even though no training runs on it, the head node
used more memory than both training workers combined. It has to run the job driver, Ray's Global
Control Store, the dashboard, and its background agents. That is a fixed tax on every single Ray
cluster. On this laptop, launching a second job does not just cost "one more model". It costs
another 1.4 to 2.8 GiB just to boot a second head node.

Measuring memory honestly also mattered. Tools like `docker stats` include the Linux kernel's file
cache, which grows whenever a job reads a dataset and can be freed at any moment. Including that
cache made memory look 0.3 to 0.4 GB worse than reality. Every memory number in this post reads
`memory.current - active_file - inactive_file` directly from the node's cgroup, showing only the
memory that truly cannot be reclaimed.

## How it's put together

![System architecture](docs/diagrams/architecture.svg)

The platform is built from a handful of small components, each doing one clear job.

- **The `rkp` CLI and Python SDK.** Gives teams simple `submit`, `status`, `logs`, `cancel`,
  `list`, `cost`, and `serve` commands.
- **A FastAPI service.** Turns a caller's API key into a team and namespace, validates the job
  settings, builds the Ray Kubernetes manifests, and packages user code into a ConfigMap.
- **An admission controller.** Checks every new job against the team's quota *before* creating a
  single object in Kubernetes.
- **A SQLite job registry.** Remembers every job, its timestamps, and its logs long after the
  temporary Kubernetes resources are deleted.
- **A reconciler loop.** Wakes up every 5 seconds to sync job state into SQLite, copy logs when a
  job finishes, delete old jobs, and admit the next job waiting in line.
- **The KubeRay operator.** Creates and tears down the Ray head and worker pods inside Kubernetes.
- **A namespace per team.** Gives every team its own isolated space guarded by a `ResourceQuota`
  and a `LimitRange`.

Two simple rules keep the whole architecture clean. First, **users never talk to Kubernetes
directly**. The API creates every object, and the `RayJob` owns everything tied to a run, so
deleting it sweeps away the Ray cluster, the submitter pod, and the code ConfigMap in one shot.
Second, **nothing permanent lives in Kubernetes**. Custom resources hold live state while SQLite
holds history. That split is what keeps queue times and cost reports accurate long after every pod
has vanished.

## My first job

Here is a real run of the smoke test, sending six tiny tasks across two worker pods.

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

Behind the scenes, the CLI sends the Python script to the API along with the team's key. The API
resolves the team from that key (it **never** trusts a namespace sent in the request body), saves a
row in SQLite, and creates a `RayJob`. KubeRay boots a fresh Ray cluster, runs the script, and shuts
the cluster down when finished. The reconciler records each state change, saves the driver logs at
the end, and deletes the `RayJob` so Kubernetes cleans up everything underneath it.

Notice those 40 seconds spent in `PENDING`. That is Kubernetes starting the head and worker pods on
two CPU cores. It is the start-up tax you pay for giving every job its own clean, isolated Ray
cluster, and you only pay it once per job.

## Training, and making it survive crashes

Next came a real machine learning workload, fine-tuning a sentiment classifier on Amazon reviews
(about 4,000 training examples and 1,000 evaluation examples). Ray Train splits the work across two
workers using PyTorch's CPU `gloo` backend, with each worker pinned to one CPU thread so they do not
fight over two physical cores.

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

It reached **85.3% accuracy** on held-out reviews, matching across three separate runs. Mid-run, the
Ray dashboard showed both workers running flat out at about 97% CPU. Two physical cores, two busy
workers, and nothing left on the table.

![Ray dashboard during training with head and 2 workers](docs/screenshots/phase-9/ray-dashboard-training-nodes.jpg)

Where does a 2-minute-13-second training job actually spend its time?

![Where a training job's time goes](docs/diagrams/job-timing.svg)

Roughly a quarter of the run goes to starting the Ray cluster before user code even begins. That is
the trade-off of throwaway clusters. On a laptop, 33 seconds of start-up buys total team isolation
and zero idle RAM between runs. On a busy production cluster full of short jobs, I would reach for
warm pools or a shared cluster instead.

### Killing a worker on purpose

A training platform that loses everything when a pod dies is not worth much, so failures are handled
at two layers.

| Failure | Handled by | Effect |
|---|---|---|
| A worker pod dies mid-epoch | Ray Train `FailureConfig(max_failures=3)` | The worker group restarts from the last checkpoint while the job stays RUNNING |
| The whole job crashes | RayJob `backoffLimit` | A fresh cluster mounts the same storage path and resumes from the checkpoint |
| A user cancels the job | The API deletes the RayJob | Every pod is torn down and the job is marked CANCELLED |

![Fault tolerance](docs/diagrams/fault-tolerance.svg)

The crucial detail is *what* gets restored. Every run starts by calling `ray.train.get_checkpoint()`
and restores not just the model weights, but also the **optimizer state, learning-rate schedule, and
epoch counter**. If you only restore the weights, the learning rate silently resets and finished
epochs run all over again.

To prove it really works rather than trusting the config, I wrote a chaos script that watches disk
until the epoch-1 checkpoint lands, then force-deletes a worker pod right in the middle of epoch 2.
In the recorded run, rank 1 hit a `gloo` connection reset, Ray Train logged
`Error count: 1 (max allowed: 3)`, restarted the workers from the epoch-1 checkpoint, and finished
epoch 2 at **85.6% accuracy in about 2m50s** compared to roughly 2m27s without a crash. The only
work lost was the interrupted partial epoch.

## Keeping teams from stepping on each other

![Admission flow](docs/diagrams/admission-flow.svg)

Multi-tenancy comes down to two separate problems, **isolation** and **fairness**.

**Isolation** lives in the API. Every request is locked to the namespace tied to the caller's API
key, so `team-b` gets an immediate `403` if it tries to inspect, read logs from, or cancel a
`team-a` job. Inside Kubernetes, RBAC restricts the API's ServiceAccount strictly to Ray resources
inside `team-*` namespaces, which the test suite verifies directly using `kubectl auth can-i`.

**Fairness** was the trickier engineering puzzle. Each team gets a quota of 2 CPUs and 4 GiB of
memory. Kubernetes normally checks quotas one *pod* at a time, which breaks down for Ray because a
Ray job is a gang of pods (head, workers, and submitter). If two jobs both grab their head pods
first and fill the quota, neither job has room left for its workers and both deadlock.

To prevent that, the API checks `current usage + the whole job` before creating a single Kubernetes
object.

- **If the job fits**, it becomes a `RayJob` immediately.
- **If it does not fit yet**, it waits as `QUEUED` in a per-team FIFO queue inside SQLite. No
  Pending pods clutter the cluster, and the reconciler admits it as soon as space opens up.
- **If it is bigger than the whole quota**, it can never fit, so the API returns an immediate `422`
  showing the exact numbers.
- **If a serving request does not fit**, the API returns a `409` instead of queueing a long-running
  service. The CLI retries that `409` automatically for a short window if a just-finished training
  job's pods are still shutting down.

![Multi-tenancy](docs/diagrams/multi-tenancy.svg)

Next, I tried to break it. In the noisy-neighbour demo, `team-a` floods the cluster with three
back-to-back jobs while `team-b` submits just one. `team-a`'s queue times climbed with every job it
piled on (**34s, 137s, 244s**). Meanwhile, `team-b`'s wait time stayed completely flat at **34s**,
identical to an empty cluster, and its job finished while two of `team-a`'s jobs were still waiting
in line. Flooding the cluster only hurt the team doing the flooding.

## Serving, and a surprise bottleneck

![Serving and autoscaling](docs/diagrams/serving-autoscaling.svg)

A trained model is only useful once someone can call it. One command (`rkp serve create`) grabs the
latest checkpoint from a finished training job and deploys it as a Ray Serve service behind
`POST /predict`, autoscaling between 1 and 3 replicas based on in-flight requests.

To test autoscaling, I ramped traffic from 1 up to 20 concurrent clients. Replicas scaled smoothly
from **1 to 3** under load and **back down to 1** about 38 seconds after traffic stopped, handling
**8,948 requests with zero errors**. Median latency moved from **12 ms** with one client to
**205 to 210 ms** with twenty.

| Idle at 1 replica | Under 20 clients at 3 replicas |
|---|---|
| ![Serve at 1 replica](docs/screenshots/phase-9/ray-dashboard-serve-1-replica.jpg) | ![Serve at 3 replicas](docs/screenshots/phase-9/ray-dashboard-serve-3-replicas.jpg) |

Then came the surprise. Throughput hit a flat ceiling around **80 to 95 requests per second**
whether 1 replica or 3 replicas were running. More replicas gave me the exact same throughput. Why?

When I profiled the pods, the model replicas were barely sweating at 27% to 36% CPU each. The real
bottleneck was the **front door**. All traffic flowed through a single `kubectl port-forward` into
Ray Serve's single Python HTTP proxy on a 1-CPU head node, and that proxy was pinned at **100% of a
core**. Because `bert-tiny` answers in just a few milliseconds, the HTTP proxy ran out of CPU long
before the model did. Autoscaling still worked as designed, and a second run on another day
reproduced the exact same pattern. Making extra replicas multiply throughput would take heavier
per-request compute (like DistilBERT or request batching), multiple proxies behind a real load
balancer, and a bigger head node.

## Seeing everything, and sending the bill

![Observability and cost](docs/diagrams/observability-cost.svg)

A shared platform you cannot inspect is a black box. Prometheus scrapes the API, the Ray pods, and
`kube-state-metrics`, feeding a Grafana dashboard that tracks job counts, queue times, runtimes,
CPU use, Serve replicas, and how close each team is to its quota.

One small design choice paid off big here. Because finished `RayJob` objects get deleted right away,
the API computes its Prometheus metrics directly **from SQLite** on every scrape. That means the
numbers survive API restarts and always agree with the CLI. Replaying the noisy-neighbour demo with
monitoring turned on makes team isolation crystal clear at a glance. `team-a`'s queue time steps up
from 34s to 141s to 246s, while `team-b`'s line stays flat at 33s.

![Grafana queue time per team during the noisy-neighbour demo](docs/screenshots/phase-7/grafana-noisy-neighbour-queueing.jpg)

**Sending the bill** is where the SQLite registry really shines. Running `rkp cost` multiplies each
job's and service's requested CPU and memory by the exact duration it held resources, using rates
from a config file. Queued jobs hold no pods and cost nothing. Here is the actual output from an
hour of running the quickstart.

```console
TEAM        JOBS  SVCS  CPU-HOURS   GB-HOURS       COST
team-a         2     2      0.089      0.204     0.0025 USD
team-b         0     0      0.000      0.000     0.0000 USD
total                       0.089      0.204     0.0025 USD
```

## A GPU that doesn't exist

My laptop has no GPU, yet I still wanted to build and test real GPU scheduling. So I patched the
Kubernetes node to advertise one *simulated* GPU (`example.com/gpu: 1`), using the exact same
mechanism a real NVIDIA device plugin uses. Any job that asks for `gpus: 1` gets a dedicated worker
pod that claims that device.

The silicon is fake, but the Kubernetes scheduling is completely real. Each team's quota allows one
GPU while the node has only one total, so the two teams have to contend for it. While `team-a` held
the GPU, `team-b`'s GPU job sat Pending for **150 seconds**, and `rkp status` surfaced the exact
reason right in the terminal (`Insufficient example.com/gpu`). Meanwhile, a normal CPU job from
`team-b`, submitted at the exact same second, sailed right past and finished in **36 seconds**.

![Grafana simulated GPUs used vs quota during the contention demo](docs/screenshots/phase-8/grafana-gpu-contention-quota.jpg)

That left just one burning question. Does this exact same platform work on a *real* GPU?

## Renting a real GPU was harder than training on it

I thought this would be the easy part. Rent a GPU, run the training job, collect the numbers, shut
it down. It turned out that training was the fast part, while simply *getting* a GPU took over a
week.

**Week one was getting permission.** A new AWS account starts with a quota of **zero** GPU vCPUs. I
requested 4 vCPUs, just enough for one `g4dn.xlarge` with a single NVIDIA Tesla T4. AWS denied it
the next day with their standard "ramp up gradually" reply. I appealed with the exact plan (one
instance, one short session, same-day teardown, guarded by a $5 budget alert), and they approved it
the following day.

**Preparing everything before spending a cent.** While waiting, I built all the real-GPU wiring
locally. One environment switch, `RKP_GPU=sim|nvidia`, picks the Kubernetes resource name, how Ray
starts, and which container image to use. I added a CUDA build of the runtime image and gave the
training script a `--gpu` flag. For the cloud infrastructure, I kept it deliberately boring, **one
EC2 instance running single-node k3s** instead of a managed EKS cluster. One server means one thing
to delete, zero control-plane fees, and the exact same single-node layout as my laptop. Two safety
nets sat underneath it all. The instance **automatically powers off and terminates after 4 hours**,
and my teardown script refuses to print "clean" unless every single resource is gone.

**Thursday brought zero GPUs anywhere.** Having quota does not mean AWS has a free GPU waiting for
you. On Thursday morning, every launch failed with `InsufficientInstanceCapacity` for both the T4
and the L4 fallback across all three Frankfurt data centres. A two-hour retry loop went nowhere, so
I called it off for the day. No instance started, so nothing was billed.

Along the way, I learned not to trust one AWS metric. The *Spot placement score* rates each zone
from 1 to 10 to predict whether a launch will succeed, and it showed **1** everywhere. For a new
account, AWS caps that score by your *Spot* quota, which was zero for GPUs. It would read 1 no
matter how many on-demand GPUs were sitting idle. The only real test is trying to launch, because
failed launches are free.

**Saturday launched on the first try.** I tried again on Saturday morning when European cloud demand
is at its lowest. The placement score still showed 1 everywhere, and yet the T4 launched on the very
first attempt.

**Then the root disk filled up.** The first setup run crashed halfway through building the CUDA
image with `no space left on device`. The AWS deep-learning image already takes up half of the 100
GB root disk, and building the CUDA image needed another 30 GB on top. Meanwhile, the machine came
with a **115 GB local NVMe scratch disk sitting completely empty**. I moved Docker's image store
onto it. The second attempt failed for a new reason because Docker's old build cache still pointed
at the layers I had just moved, so the setup script now clears that cache too. The third attempt
succeeded. Those three setup tries ate about 40 minutes, which is a very honest snapshot of real
cloud GPU engineering.

### What happened on the GPU, in nine screenshots

![Bootstrap highlights](docs/screenshots/phase-8/aws-gpu-01-bootstrap.jpg)

**1. Setup.** The box reports a **Tesla T4 with 15 GB** and a driver new enough for CUDA 13. Docker
moves onto the NVMe disk (109 GB free there versus 44 GB left on the main disk). Kubernetes now
advertises `nvidia.com/gpu: 1`, the CUDA image builds cleanly, and both teams receive quotas counted
in real GPUs.

![GPU smoke pod](docs/screenshots/phase-8/aws-gpu-02-smoke-test.jpg)

**2. The smoke test.** Before involving Ray, a tiny throwaway pod requests one GPU and asks PyTorch
what it sees. It reports `Tesla T4 sm_75` and runs a quick matrix multiplication on the GPU. If the
driver or PyTorch build were mismatched, I would catch it here in one minute instead of debugging
deep inside a Ray job.

![The GPU as a Kubernetes resource](docs/screenshots/phase-8/aws-gpu-03-node-gpu.jpg)

**3. The GPU as a Kubernetes resource.** The node offers 4 CPUs, 16 GB of RAM, and **one GPU**, and
that GPU is fully claimed (1 of 1) by the training job's worker pod. At the bottom, `team-a`'s quota
reads `requests.nvidia.com/gpu 1 / 1`. The exact quota rules I built against a simulated GPU now
guard real hardware with zero code changes.

![bert-tiny on the T4](docs/screenshots/phase-8/aws-gpu-04-tiny-job-t4.jpg)

**4. The same job, on the GPU.** Same `rkp submit` command, now asking for one GPU worker. The model
moves to `cuda:0`, and the two epochs finish in **2.2 and 1.5 seconds**, down from 33.8 and 35.4
seconds on my laptop. That is roughly **20 times faster** per epoch, hitting 85.0% accuracy versus
85.3% on two CPU workers.

Look at total job time, though. Submit to done took **112 seconds**, compared to 2m13s to 2m27s on
the laptop. The epochs flew by, yet `bert-tiny` is so small that starting the cluster and loading
the model still dominate wall time. A GPU only earns its keep when you give it real work.

![nvidia-smi during training](docs/screenshots/phase-8/aws-gpu-06-nvidia-smi-training.jpg)

**5. Real work.** So I gave it DistilBERT, about 15 times bigger. Now `nvidia-smi` shows the T4
running at **99% utilization, drawing 63 of its 70 watts**, and using 2.3 GB of memory. The only
process on the card is `ray::RayTrainWorker`, running inside a Kubernetes pod.

![Ray dashboard cluster view](docs/screenshots/phase-8/aws-gpu-05-ray-dashboard-cluster.jpg)

**6. Ray's view.** The Ray dashboard shows the job's two nodes, the head coordinating at 11% CPU and
the GPU worker at 100% CPU feeding the T4 at 99%. One small quirk stands out. The head node *also*
displays 99% GPU because both pods read the same physical card. Because k3s runs pods with the
NVIDIA runtime by default, every pod using this image can *see* the GPU, even though only the worker
requested it and uses it. In production, a `RuntimeClass` hides the GPU from pods that did not ask
for one.

![Ray dashboard jobs view](docs/screenshots/phase-8/aws-gpu-07-ray-dashboard-jobs.jpg)

**7. The job itself.** Running for 1m13s with the exact wrapped command the platform generated.

![DistilBERT on the T4](docs/screenshots/phase-8/aws-gpu-08-distilbert-job-t4.jpg)

**8. The payoff.** One DistilBERT epoch took **43 seconds** and reached **92.5% accuracy**, more
than seven points higher than `bert-tiny` on the exact same 1,000 reviews. On two laptop cores, this
model is far too slow for quick iteration. That is the real argument for a GPU. It is not just about
running a tiny model faster, it makes a much better model practical.

![Teardown](docs/screenshots/phase-8/aws-gpu-09-teardown-clean.jpg)

**9. The most important screenshot.** The teardown script deletes the instance, the firewall rule,
and the SSH key, verifies that nothing tagged for the project remains, and prints **clean**. I then
double-checked all 17 AWS regions my account can use and found nothing left behind anywhere.

### The bill

| Metric | My laptop (2 CPU workers) | AWS g4dn.xlarge (1x T4) |
|---|---|---|
| bert-tiny, time per epoch | 33.8s / 35.4s | **2.2s / 1.5s** |
| bert-tiny, accuracy | 85.3% | 85.0% |
| bert-tiny, submit to done | 2m13s to 2m27s | 112s |
| DistilBERT, 1 epoch | not practical | **43s, 92.5%** |
| GPU during training | none | 99%, 63 W / 70 W, 2.3 GB |

The instance ran for **50.6 minutes**, and the total bill came to **about $0.57**. Best of all, the
platform itself needed **zero code changes**. The same API, CLI, quotas, checkpoints, and reconciler
ran untouched with one switch flipped to `nvidia`. Every fix during that hour was in the setup
script, never in the platform.

## The trade-offs I made on purpose

| Decision | Alternative | Why |
|---|---|---|
| **One Ray cluster per job** | One long-lived shared cluster | Clean isolation, custom sizing per job, and nothing idling, at the cost of start-up time |
| **An API in front of Kubernetes** | Give teams `kubectl` | Enforces team scoping, hides YAML, and keeps durable job history |
| **SQLite registry** | Read state from Kubernetes | Finished objects get deleted, while queue time and cost need permanent timestamps |
| **Checkpoints on a host folder** | MinIO or S3 | Equivalent on a single node and saves about 500 MB of RAM |
| **`bert-tiny` by default** | DistilBERT | Keeps every iteration under 10 minutes on 2 CPU cores |
| **Every version pinned** | `latest` tags | Reproducible builds, enforced automatically by a test |

None of these shortcuts are free. Throwaway clusters add 30 to 40 seconds per job. Owning an API
means owning its failure modes. SQLite only allows one writer at a time. They are the right calls
*for this laptop*, and each one has a clear production upgrade listed below.

## How I know any of this is true

Every number in this post comes from an automated test or a recorded run.

![Testing layers](docs/diagrams/testing-pyramid.svg)

The repo has **112 unit tests** that run with no cluster needed, plus **17 end-to-end tests** that
run against the real kind cluster in about 17 minutes, covering the worker-kill chaos test, the
noisy-neighbour demo, and RBAC checks. GitHub Actions runs the fast layers on every push. The one
thing I deliberately *do not* assert automatically is latency. Enforcing a millisecond threshold on
a busy two-core laptop would test the laptop, not the platform.

## What broke along the way

Clean results tables hide the bugs that bit hardest. These five taught me the most.

**1. Two sources of truth disagree for a few seconds.** At first, the API freed a job's quota the
moment it deleted the job. Kubernetes sees it differently and keeps counting a job's pods until they
actually finish terminating a few seconds later. So the API admitted the next job too early and
Kubernetes rejected its pods with `exceeded quota`. On Grafana, you could actually watch memory bump
against the 4 GiB ceiling.

![The quota hand-over gap, and the fix](docs/diagrams/quota-handover.svg)

The fix was to stop pretending the API knows better than the cluster. The API now counts pods that
are still terminating using the exact same rule Kubernetes uses internally, and an automated test
asserts that zero `exceeded quota` events happen.

**2. A worker that is slightly too small does not crash, it hangs.** Ray's own background processes
consume about 0.45 GB per worker before a single line of user code runs. With a 512Mi limit, Ray's
memory monitor kept killing my task, retrying it, and killing it again forever. The job stayed
`RUNNING` indefinitely with no crash and no alert. Always measure a framework's baseline footprint
before sizing pods.

**3. Not every unused process can be turned off.** Dropping the autoscaler monitor saved 115 MB per
head. The next obvious target was the unused Ray Client server (~112 MB), yet setting its port to 0
crashes the head because Ray rejects port 0. Some fixed overhead just comes with the framework.

**4. Patching a node is not instant.** After adding the simulated GPU, Kubernetes took 10 to 30
seconds to actually advertise it as allocatable, so anything scheduled right away saw zero GPUs.
The setup script now waits until the GPU really shows up.

**5. The obvious metric can lie.** Summing Ray Serve's "healthy replica" metric undercounted live
replicas. Switching the Grafana panel to the autoscaler's target replica count gave the true number
immediately.

## What I'd change for production

Every laptop shortcut has a clear next step for production.

- **S3 or GCS for checkpoints**, because a host folder only works on one node.
- **SSO (OIDC) instead of API keys**, so real people have real identities.
- **Postgres instead of SQLite**, so the API can run more than one replica.
- **A watch-based controller instead of polling every 5 seconds**, to scale cleanly to thousands of
  jobs.
- **Kueue** for mature fair sharing and preemption, replacing my hand-rolled queue.
- **Separate CPU and GPU node pools**, with taints and a `RuntimeClass`. Moving from a simulated GPU
  to a real one is already proven, so what remains is the multi-node plumbing.

## What I took away

- **You do not need a giant cluster to learn cluster engineering.** A tight hardware budget actually
  *exposed* real problems, like the quota race, the hanging worker, and the proxy bottleneck, that a
  big cluster would have hidden.
- **Measure instead of guessing.** Page cache, framework overhead, and misleading metrics all looked
  fine on paper until I measured them carefully.
- **On real GPUs, the hardest part is not the GPU.** Quotas, capacity, disks, and drivers took far
  longer than the training itself. Simulating the GPU locally first meant the platform just worked
  when real hardware arrived.

The whole project is open source, including the architecture notes, build plan, all nine recorded
demos, and a quickstart that trains, serves, and prices a model in about six minutes at
**[github.com/Ridzzz0Alam/ray_on_kubernetes](https://github.com/Ridzzz0Alam/ray_on_kubernetes)**.
