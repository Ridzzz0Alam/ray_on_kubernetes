# Demo: the training job on a real cloud GPU (PLAN Phase 8, optional)

The same platform and the same `train.py`, on one AWS **g4dn.xlarge** (1x NVIDIA T4) or, if there is no T4 capacity,
**g6.xlarge** (1x L4), both 4 vCPU / 16 GiB,
running single-node **k3s** instead of kind. The only platform change is `RKP_GPU=nvidia`
(ARCHITECTURE §7): GPU workers request `nvidia.com/gpu`, Ray gets `--num-gpus 1`, pods run the CUDA image.

**Cost:** $0.658/h (g4dn) or $1.006/h (g6) for the instance, plus ~$0.013/h for the 100 GB disk and $0.005/h for the
public IPv4 address. The recorded run took 50.6 min on g4dn: **~$0.57**.
**Owner approval is needed at the time** (AGENTS.md §4). Teardown happens in the same session, always.

## Why k3s on one instance, not EKS

One machine = one thing to delete. No EKS control-plane fee ($0.10/h), no node group, no VPC work. It is
single-node like kind, so the hostPath mounts (`/shared/data`, `/shared/checkpoints/<team>`) work unchanged
and no PVC is needed.

## What gets created (all tagged `Project=rkp-gpu`)

| Resource | Notes |
|---|---|
| Key pair `rkp-gpu` | private key in `~/.ssh/rkp-gpu.pem`, deleted by `down.sh` |
| Security group `rkp-gpu` | default VPC, inbound SSH from the laptop's public IP only. The API stays on the instance's localhost |
| Instance `g4dn.xlarge` or `g6.xlarge` | Deep Learning Base OSS NVIDIA Driver AMI (Ubuntu 24.04), IMDSv2 only, 100 GB gp3 root volume deleted on termination. **Powers itself off after 4 h, and power-off = terminate** |

Teardown: `scripts/cloud/down.sh`. It is idempotent, finds everything by tag and name, and exits non-zero unless
the check at the end shows nothing left.

## Before

```bash
aws login                                   # sessions expire
aws service-quotas get-service-quota --service-code ec2 --quota-code L-DB2E81BA \
    --region eu-central-1 --query Quota.Value   # must be >= 4
git status                                  # up.sh copies git HEAD only
scripts/cloud/capacity.sh                   # read-only: per-AZ capacity score 1-10; >= 5 is a good sign
```

On 2026-12-03 (Thu, 10:30 CET) every type scored 1 in every AZ and every launch was refused. On 2026-12-05
(Sat, 08:07 CET) every type scored 1 again, yet g4dn.xlarge launched on the first attempt. **The score is
meaningless for this account:** for an account with no Spot history, AWS caps it by the Spot quota, and the
"All G and VT Spot Instance Requests" quota (`L-3819A6DF`) is 0. Failed launches cost nothing, so just start the
retry loop; capacity is better when demand is low (early morning CET at the weekend).

The $5/month AWS Budget alerts at 85% / 100% of actual spend.

## Run

```bash
# 1. Laptop: create the instance and copy the repo (~4 min once one launches). Tries g4dn.xlarge, then
#    g6.xlarge, in every AZ, every 10 min for RETRY_MINUTES. Don't pipe it: the attempt log would be buffered.
(CONFIRM=yes RETRY_MINUTES=120 scripts/cloud/up.sh || scripts/cloud/down.sh)

# 2. Instance: k3s + NVIDIA device plugin + KubeRay + CUDA image + data + teams (~15-20 min).
#    Ends with a smoke pod: torch version, CUDA version, the GPU name ("Tesla T4" sm_75 / "NVIDIA L4" sm_89)
#    and a GPU matmul.
scripts/cloud/ssh.sh 'cd ray_k8s && scripts/cloud/bootstrap.sh'

# 3. Instance: the API (in the background) and the job
scripts/cloud/ssh.sh
cd ray_k8s
RKP_GPU=nvidia RKP_KUBE_CONTEXT=default nohup make api > api.log 2>&1 &
uv run rkp submit workloads/train --script train.py --workers 0 --gpus 1 --memory 4Gi \
    -- --gpu --workers 1 --profile tiny --epochs 2
uv run rkp logs <job-id> | grep -E "device|\[rank 0\]|final metrics|wall time"
```

Expect `Moving model to device: cuda:0` and two epoch lines. Compare `epoch_seconds` with the laptop's
33.8s / 35.4s (2 CPU workers, ARTICLE.md). With bert-tiny the GPU is mostly idle (4.4M parameters, 4,000
examples), so the honest result may be "about the same". Fixed costs dominate.

Optional, if time allows (it says more about the GPU):

```bash
make data PROFILE=distilbert RKP_IMAGE=rkp-ray:2.59.0-1-cu130
uv run rkp submit workloads/train --script train.py --workers 0 --gpus 1 --memory 4Gi \
    -- --gpu --workers 1 --profile distilbert --epochs 1
```

Record for the write-up: the smoke-pod output, `nvidia-smi` during an epoch, the job's metrics and wall
time, and `kubectl --context default describe node | grep -A3 nvidia.com/gpu`. Save terminal captures to
`docs/screenshots/phase-8/`.

## After (same session, always)

```bash
scripts/cloud/down.sh     # must end with "clean"
```

Then report what was created and confirm it was deleted (AGENTS.md §4), and add the numbers to PLAN.md and
PROGRESS.md.

## Recorded run (2026-12-05)

One **g4dn.xlarge** (Tesla T4, 15 GB) in eu-central-1, launched at 07:09:36 UTC on the first attempt and terminated
by `down.sh` at 08:00:10 UTC: **50.6 min, ~$0.57**. `down.sh` ended with "clean", and an independent API check found
no instances, volumes, security groups, key pairs or elastic IPs left.

| | Laptop (kind, 2 CPU workers) | Cloud (k3s, 1x T4) |
|---|---|---|
| bert-tiny, 2 epochs: epoch time | 33.8s / 35.4s | **2.2s / 1.5s** |
| bert-tiny: eval accuracy | 0.853 | 0.850 |
| bert-tiny: submit → SUCCEEDED | 2m13s–2m27s | 112s (36s of it training) |
| DistilBERT, 1 epoch | not run (opt-in, too slow on 2 cores) | **43s, accuracy 0.925**, 101s training wall time, 156s end to end |
| GPU during the DistilBERT epoch | – | 99% utilisation, 63 W / 70 W, 2.3 GB of 15 GB |

The epochs are ~20x faster, but for bert-tiny the job's fixed costs (cluster start-up, driver, model load) still
dominate end to end. DistilBERT is where the GPU earns its keep. The platform code was unchanged: the same
`rkp submit`, with `RKP_GPU=nvidia` picking `nvidia.com/gpu`, Ray's `GPU` resource and the CUDA image.

What went wrong on the way (all fixed in `bootstrap.sh`): the first bootstrap ran out of disk building the CUDA
image (the DLAMI takes ~50 GB of the 100 GB root disk), so docker's image store now goes on the instance's unused
115 GB NVMe disk. The k3s image import still lands on the root disk and used ~25 GB, leaving 17 GB free: enough,
but the next thing to move if anything grows. The Ray dashboard shows the T4 at 99% on the head node too: every pod
can see the GPU because k3s uses the NVIDIA runtime by default, but only the worker requests `nvidia.com/gpu`.

![Bootstrap highlights](../screenshots/phase-8/aws-gpu-01-bootstrap.jpg)
![GPU smoke pod: torch sees the T4 through Kubernetes](../screenshots/phase-8/aws-gpu-02-smoke-test.jpg)
![The GPU as a Kubernetes resource: node allocatable, in use, team-a quota](../screenshots/phase-8/aws-gpu-03-node-gpu.jpg)
![bert-tiny, 2 epochs on the T4](../screenshots/phase-8/aws-gpu-04-tiny-job-t4.jpg)
![Ray dashboard: the GPU worker at 99% GPU](../screenshots/phase-8/aws-gpu-05-ray-dashboard-cluster.jpg)
![nvidia-smi during the DistilBERT epoch](../screenshots/phase-8/aws-gpu-06-nvidia-smi-training.jpg)
![Ray dashboard: the DistilBERT job running](../screenshots/phase-8/aws-gpu-07-ray-dashboard-jobs.jpg)
![DistilBERT, 1 epoch on the T4](../screenshots/phase-8/aws-gpu-08-distilbert-job-t4.jpg)
![Teardown: down.sh ends with "clean"](../screenshots/phase-8/aws-gpu-09-teardown-clean.jpg)

Raw terminal output: `docs/screenshots/phase-8/0*.txt` (bootstrap attempts 1–3, node/quota, both jobs' logs,
`nvidia-smi`, teardown).
