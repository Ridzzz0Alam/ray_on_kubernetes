# Demo: distributed training with Ray Train (Phase 3)

A sentiment classifier is fine-tuned across **two Ray Train workers** (PyTorch, CPU `gloo` backend), submitted
through the platform like any other job. On a 2-core laptop the default `bert-tiny` model reaches **85.3%**
accuracy on held-out reviews in about two minutes, end to end.

Recorded 2026-11-23 on the dev laptop (single-node kind, KubeRay 1.7.2, Ray 2.59.0, torch 2.15.0 CPU); the
Ray dashboard screenshots are from a later run of the same job, taken during Phase 9 (committed 2026-11-27).

## How it works

- **Data:** an Amazon reviews sentiment subset, about 4,000 training and 1,000 evaluation examples, max length 128.
  `make data` downloads and tokenizes it once into `.shared/data` with the platform's own image, so training pods
  never touch the network ([`workloads/train/prepare_data.py`](../../workloads/train/prepare_data.py)).
- **Models** ([`workloads/train/profiles.py`](../../workloads/train/profiles.py)): `tiny` = `prajjwal1/bert-tiny`
  (~4M parameters, the default) and `distilbert` (opt-in, too slow for this laptop). Hugging Face revisions are pinned.
- **Training** ([`workloads/train/train.py`](../../workloads/train/train.py)): `TorchTrainer` with
  `ScalingConfig(num_workers=2)`, `torch.set_num_threads(1)` per worker so the two workers don't fight over two
  physical cores, and an all-reduced evaluation after every epoch. Metrics go to Ray with `ray.train.report`.
- **Platform wiring:** the API mounts `/shared/data` read-only and the team's own checkpoint directory
  (`/shared/checkpoints/<team>`) on the head and workers, and passes `RKP_JOB_ID`, `RKP_TEAM`, `RKP_STORAGE` and
  `RKP_DATA`. Head 3 Gi, workers 1536Mi.

## Run it

```bash
make up && make teams && make keys     # once
make data                              # once: ~1 min, 62 MB in .shared/data
make api                               # in another terminal
uv run rkp submit --team team-a workloads/train --script train.py -- --profile tiny --epochs 2
uv run rkp logs <id> --team team-a | grep 'rank 0'
```

## Output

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

Mid-run, the Ray dashboard shows the head (holding the driver) and both workers at about 97% CPU each:

![Ray dashboard during training: head + 2 workers](../screenshots/phase-9/ray-dashboard-training-nodes.jpg)

![Ray dashboard: the training job running](../screenshots/phase-9/ray-dashboard-training-job.jpg)

## Recorded results

| Check | Result |
|---|---|
| Accuracy (1,000 held-out reviews) | **85.3%** after 2 epochs (85.1% after 1), the same in 3 separate runs |
| Epoch time, 2 workers | ~35s (33.8s / 35.4s in the run broken down below) |
| Submit → SUCCEEDED | **2m13s–2m27s** across runs (146s in the output above); 97s of it training in the first recorded run |
| Node RAM, peak (without page cache) | **6.9 GiB**: head 2.76 GiB, each worker 1.33 GiB, the rest ~1.5 GiB. Budget ~7 GiB |
| Acceptance (PLAN.md) | `tiny`, 2 epochs, 2 workers in **under 10 min** with eval accuracy **above 75%**, submitted with `rkp submit` |

Where a 2m13s job's time goes: about **33s** of Ray cluster start-up before any user code runs, then **100s** in
the driver, of which the two epochs are 33.8s and 35.4s:

![Where a training job's time goes](../diagrams/job-timing.svg)

## What it showed

- **The memory budget is tight, and the head is the biggest item.** It carries the driver, the GCS, the dashboard
  with its ~10 subprocesses and Train's helper actors, so it outweighs both workers combined. That's why the platform
  runs one Ray cluster at a time on this laptop, and why monitoring is kept minimal.
- **Measure memory the way Ray does:** `memory.current − active_file − inactive_file`. Raw cgroup numbers and
  `docker stats` include page cache and read 0.3–0.4 GB worse.
- `bert-tiny` on Hugging Face has no `model_type` or tokenizer config, so `prepare_data.py` loads it with the BERT
  classes and re-saves it complete.
- These Phase 3 runs had no checkpoints yet; checkpoint, resume, retry and cancel came next
  ([lifecycle.md](lifecycle.md)).
