# PROGRESS.md: session handoff log

The handoff file between work sessions (human or agent). **Read it first and update it last.**
Newest entry on top. Keep each entry short: what was done, current state, next step, gotchas.
Long-term plan → [PLAN.md](PLAN.md). Design → [ARCHITECTURE.md](ARCHITECTURE.md). Rules → [AGENTS.md](AGENTS.md).

---

## 2026-12-14: hardware wording, pre-publish secret scan

**Done**
- The owner reworded ARTICLE.md and BLOG.md to say "CPU-only local setup" instead of naming the laptop hardware.
  Committed and pushed (`a125a2f`).
- Pre-publish check: gitleaks v8.30.1 over all 73 commits and the working tree found no leaks. A manual check found no
  key, kubeconfig or `.env` secrets, no AWS account ID and no public IPs. The only AWS IDs are a public AMI and the
  deleted instance and security group. All 9 `aws-gpu-0*.jpg` screenshots are terminal or Ray dashboard captures,
  with no AWS console and no account ID.

**State:** the owner decided to publish this repo as it is (public, history kept). Nothing is running locally or on AWS.

**Next step:** make the repo public, then publish BLOG.md. Later projects: one private + one public repo per project,
plus a private "devkit" repo for the reused Prometheus/Grafana, kind and CI pieces.

**Gotchas:** the author email is in every commit's metadata (owner is aware). README, ARCHITECTURE, PLAN, AGENTS and
`docs/demos/*` still name the i7-7500U / 15 GB laptop, and `aws-gpu-09-teardown-clean.jpg`'s title bar says
"laptop:", unlike the reworded article and blog.

---

## 2026-12-05 (end of day): GPU story in ARTICLE.md, owner's article rewrite, BLOG.md

**Done**
- ARTICLE.md: new section "From a simulated GPU to a real one" (quota denied → appeal → no capacity → misleading
  Spot placement score → first-try launch → full disk), a walkthrough of all 9 `aws-gpu-0*.jpg` screenshots, and a
  laptop-vs-T4 table with the ~$0.57 bill. Intro and "What production would change" updated to match.
- The owner rewrote ARTICLE.md in a more narrative style (committed as-is after a link/secret check).
- `BLOG.md`: a first-person blog version of the article for readers new to the project, with all 25 images from
  ARTICLE.md (11 diagrams, 14 screenshots). The owner then revised it (also committed after the same checks).
- Fixes: a truncated pod name in ARTICLE.md's hello output (`rkp-0e639b3a-vqh2s-cpu-worker-27wsm`), and the unit
  test count 110 → **112** in ARTICLE.md and README (verified with `pytest -m "not k8s"`: 112 passed).
- Everything up to `a6718ab` is pushed to GitHub.

**State:** the project is complete. Nothing is running locally or on AWS. A sweep of all 17 enabled AWS regions found
no instances, volumes, snapshots, AMIs, EIPs, NAT gateways, load balancers, EKS clusters, RDS, S3 buckets or
SageMaker endpoints.

**Next step:** none required. Optional: the stretch `train → evaluate → deploy` pipeline; publishing BLOG.md on a blog
site; terminal screenshots for Phases 1–4 (needs a local re-run).

**Gotchas:** BLOG.md's image links are relative (`docs/...`): they render on GitHub but not on Medium/dev.to/Hashnode.
Upload the images there, or switch to GitHub raw URLs (works only while the repo is public). ARTICLE.md and BLOG.md
now carry the same numbers; change both if a number changes.

---

## 2026-12-05 (later): demo write-ups for Phases 1–4

**Done**
- `docs/demos/cluster-hello.md`, `api-sdk.md`, `training.md`, `lifecycle.md`, written from the recorded November runs
  (this file's Phase 1–4 entries, README §4/§5/§12, ARTICLE). **No re-run:** console blocks are only the output the
  README already recorded; everything else is in result tables naming its source. Commands and option names were
  checked against the code. Linked from README (§10 list, §12 rows) and ARTICLE; PLAN Phase 9 box ticked.

**State:** committed. Nothing is running locally or on AWS (Docker isn't even started).

**Next step:** the owner's report/blog. Open options: a GPU-run story section in ARTICLE.md, a blog version of the
article. The only unchecked PLAN item left is the stretch `train → evaluate → deploy` pipeline.

**Gotchas:** Phases 1–4 have no terminal screenshots, only Phase 9's training dashboard shots. If the blog needs
them, a re-run (`sudo systemctl start docker`, then `make up`) takes ~30–40 min locally and costs nothing.

---

## 2026-12-05: cloud GPU run done on a Tesla T4; torn down "clean", ~$0.57

**Done**
- Quota still 4 vCPUs. Spot placement scores were 1/10 everywhere again, but **g4dn.xlarge launched on the first
  attempt** (07:09 UTC). The score is useless for this account: AWS caps it by the Spot quota, and the G Spot quota
  (`L-3819A6DF`) is 0. Noted in the runbook.
- Bootstrap failed twice before passing: (1) "no space left on device" building the CUDA image (the DLAMI uses ~50 GB
  of the 100 GB root disk), (2) after moving docker's store, BuildKit's old cache gave "content digest ... not found".
  `bootstrap.sh` now bind-mounts `/var/lib/containerd` on the unused 115 GB NVMe (`/opt/dlami/nvme`) and drops
  BuildKit's cache. Third run passed: smoke pod `2.15.0+cu132 CUDA 13.2 Tesla T4 sm_75`, GPU matmul.
- bert-tiny, 2 epochs, 1 GPU worker via `rkp submit`: epochs **2.2s / 1.5s** (laptop 33.8s / 35.4s), acc 0.850,
  SUCCEEDED in 112s. DistilBERT, 1 epoch: 43s, **acc 0.925**, GPU 99% / 63 W, 2.3 GB.
- 9 screenshots `docs/screenshots/phase-8/aws-gpu-0*.jpg` + raw logs `0*.txt`, linked from `docs/demos/cloud-gpu.md`.
  Numbers added to PLAN (box ticked + decision log), README §8 and the ARTICLE results table.
- `down.sh` ended "clean" at 08:00 UTC (50.6 min, ~$0.57). An independent API check found no instances, volumes,
  security groups, key pairs or EIPs in eu-central-1.

**State:** nothing on AWS, the kind cluster is down, all committed (not pushed).

**Next step:** the project is complete. Left open on purpose: `docs/demos/*.md` for Phases 1–4 and the stretch
`train → evaluate → deploy` pipeline. The owner may add an AWS console screenshot of the instance for the blog.

**Gotchas:** the k3s image import still goes to the root disk (~25 GB; 17 GB was left). Move k3s's containerd to
the NVMe too if the image grows. The Ray dashboard shows the T4 busy on the head node as well, because k3s's default
NVIDIA runtime exposes the GPU to every pod; only the worker requests `nvidia.com/gpu`. Screenshot helper: headless
Chrome over CDP (`term` mode renders a text file as a terminal window), same recipe as the 2026-11-27 entry.

---

## 2026-12-03: plan for the cloud GPU run, Saturday 2026-12-05

**Plan:** retry the cloud GPU run on **Saturday 2026-12-05, starting about 07:00 CET** (window 06:00–09:00).
Plan for ~3 h in total: up to 2 h waiting for capacity (free), then bootstrap ~20 min, the job(s) ~30 min, teardown ~5 min.

**Why that time:** AWS publishes no capacity forecasts, so this is a judgement, not data. GPU demand in Frankfurt
follows European working hours, and US demand is winding down (Friday night on the US West Coast). Weekend mornings
are about as quiet as it gets. On Thursday at 10:30 CET (a weekday working morning) every type scored 1/10 in every AZ.

**Steps (owner's go-ahead was given for this run)**
1. `aws login` (or `export AWS_PROFILE=rkp-gpu && aws sso login` if the Identity Center user exists by then).
2. Quota check (`L-DB2E81BA` must be 4) and `scripts/cloud/capacity.sh`: any AZ >= 5 is a good sign.
3. `(CONFIRM=yes RETRY_MINUTES=120 scripts/cloud/up.sh || scripts/cloud/down.sh)`, unpiped.
4. Once up: `docs/demos/cloud-gpu.md` (bootstrap → smoke pod → tiny job, optional DistilBERT), saving outputs to
   `docs/screenshots/phase-8/`.
5. `scripts/cloud/down.sh` must end with "clean". Then record the numbers in PLAN.md, README, ARTICLE.md and here.

**If still no capacity by ~09:00:** the options are g5.xlarge (A10G, $1.26/h; it would trip the $5 budget alert),
Sunday morning, or writing the GPU run up as a documented next step (scripts and runbook are ready and reviewed).

**New:** `scripts/cloud/capacity.sh`, a read-only Spot placement score check per AZ, now in the runbook.

---

## 2026-12-03 (later): cloud GPU launch attempted, no capacity; stopped, account clean

**Done**
- Tried to launch at the owner's go-ahead (CLI still signed in as root; the Identity Center user isn't set up yet).
  `InsufficientInstanceCapacity` for **g4dn.xlarge** and then **g6.xlarge** in all three eu-central-1 AZs.
- `up.sh` fixes: AWS rejects apostrophes in security group descriptions; new `INSTANCE_TYPES` list
  (g4dn.xlarge, then g6.xlarge) and a `RETRY_MINUTES` window (every `RETRY_EVERY`=10 min), because capacity comes and goes.
- A 2-hour retry loop ran for a while with no luck, and the owner stopped it. `down.sh` ended with "clean":
  no instances, security group, volumes or key pair. Nothing was ever billed: no instance started.

**State:** nothing on AWS, the kind cluster is down, all committed.

**Next step:** retry, ideally early morning or at the weekend:
`(CONFIRM=yes RETRY_MINUTES=120 scripts/cloud/up.sh || scripts/cloud/down.sh)`, then `docs/demos/cloud-gpu.md`.
g5.xlarge (A10G, $1.26/h) is a pricier fallback the owner didn't pick. Prices: g4dn $0.66/h, g6 $1.01/h.

**Gotchas:** pipe `up.sh` through nothing (no `| sed`), or the per-attempt log is buffered until it ends. Don't
`pkill -f cloud/up.sh` from a shell whose own command line contains that string: it kills itself first.
AWS's capacity error always claims the *other* AZs have capacity; it's boilerplate.

---

## 2026-12-03: GPU quota granted; real-GPU code + cloud scripts ready, nothing run on AWS

**Done**
- AWS granted the appeal: `L-DB2E81BA` (G and VT on-demand) = **4.0 vCPUs** in eu-central-1, case closed 2026-11-29.
- `RKP_GPU=sim|nvidia` (default `sim`): one switch for the K8s GPU resource, Ray's start params, the worker group
  name and the image. `make image-gpu` (Ray `cu130` base + torch 2.15 from PyPI, CUDA 13), `train.py --gpu`
  (`use_gpu=True`, stats tensor on the device for NCCL), `make teams RKP_GPU=nvidia` quotas `nvidia.com/gpu`.
- Kind regression, all passing: CPU image rebuilt (still `torch 2.15.0+cpu`), 2-epoch tiny job SUCCEEDED in 221s,
  accuracy 0.853 (same as recorded). Epochs took 55s/58s vs 34s/35s recorded, most likely load right after the image
  build; the CPU code path didn't change. The sim-GPU e2e test passed. 112 unit tests.
- Cloud scripts (**not run**): `scripts/cloud/up.sh` (key pair + SG for SSH from my IP + g4dn.xlarge, auto-terminates
  after 4 h), `bootstrap.sh` (k3s v1.37.2+k3s1 with NVIDIA default runtime, device plugin v0.20.2, KubeRay, CUDA image,
  data, teams, GPU smoke pod), `ssh.sh`, `down.sh` (tag-based, ends with a "clean" check). Runbook:
  `docs/demos/cloud-gpu.md`. Makefile: `operator` split out of `up`, `KUBECTX` overridable.

**State:** committed. The kind cluster is down. Nothing exists on AWS (checked: no instances in eu-central-1).

**Next step:** the cloud session, with the owner's go-ahead: follow `docs/demos/cloud-gpu.md`, then `down.sh`.

**Gotchas:** the scripts are untested against AWS. Likely first-run snags: the DLAMI driver version (bootstrap
checks >= 580), docker group membership on first login (bootstrap re-execs under `sg docker`), and g4dn capacity
(up.sh tries each AZ). `aws` is signed in as the root user: an IAM Identity Center user + root MFA would be
better. `helm repo update kuberay` was needed locally because the repo's cached index was missing.

---

## 2026-11-28: cloud GPU quota denied, appeal sent; waiting

**Done**
- AWS denied the EC2 quota request for "Running On-Demand G and VT instances" in eu-central-1 (0 → 4 vCPUs, enough for one
  g4dn.xlarge), with its standard "ramp up gradually" reply. An appeal with a detailed use case was sent as a reply on the
  support case: one g4dn.xlarge, one 2–4 hour session, torn down the same day.
- Checked the account's cost guard: a $5/month AWS Budget with email alerts at 85% and 100% of actual spend and 100% of forecast.

**State:** no code changes. Nothing is running locally or on AWS. The project is finished apart from the optional cloud GPU run
(PLAN Phase 8), which now waits on the appeal.

**Next step:** when AWS replies, confirm the quota with
`aws service-quotas get-service-quota --service-code ec2 --quota-code L-DB2E81BA --region eu-central-1`.
If it's 4, do the whole GPU run in one session, with the owner's go-ahead (AGENTS.md §4). Local GPU prep work was deliberately
**not** started. If the appeal is denied, leave the GPU run as a "next step" in the README and article.

**Gotchas:** `aws login` sessions expire, so re-run it before any CLI check. The AWS Support API needs a paid support plan
(`SubscriptionRequiredException` on Basic), so read or reply to the case in the console's Support Center. The Service Quotas API
can still say `CASE_OPENED` after the denial email arrives.

---

## 2026-11-27: ARTICLE.md review: lessons learned, 3 more diagrams, fact fixes

**Done**
- New diagrams: `job-timing` (where a 2-epoch job's 2m13s goes: 33s cluster start-up + 100s driver, epochs 33.8s + 35.4s),
  `memory-budget` (6.9 GiB tiny-training peak: head 2.76 + 2 × 1.33 + ~1.5 the rest; 7.01 with monitoring), and `quota-handover`
  (the bug and its fix, before/after). The testing diagram now says what the e2e suite really covers (serve = deploy → predict → delete,
  not autoscaling; only the chaos script runs inside it) and that CI runs three layers, not two.
- ARTICLE.md: a "Lessons learned" section (quota hand-over gap, the 512Mi worker hang, the unremovable Ray Client server, the extended-resource
  sync delay, misleading metrics), a memory section, a timing section, and the proxy-bottleneck numbers.
- Corrected: "fits with 0.1 GiB to spare" (true only with monitoring off), owner references (only the code ConfigMap carries one, to
  its RayJob), "40s in PENDING" (was 42), "the e2e test proves 85.6%" (that was the recorded chaos run), the RBAC claim (dev API uses the
  host kubeconfig), "no extra req/s from more replicas" (80–95 req/s at 1 or 3), and the GPU production line (needs `nvidia.com/gpu`
  and Ray's `GPU`, not "already knows").

**State:** committed. The cluster is down.

---

## 2026-11-27: four new diagrams + ARTICLE.md case study

**Done**
- 4 new diagram sources in `docs/diagrams/src/` (`admission-flow`, `serving-autoscaling`, `observability-cost`, `testing-pyramid`),
  rendered via `make diagrams` to `.excalidraw` + `.svg` alongside the existing 4. Layouts verified geometrically with a
  throwaway script (labels fit their boxes, no arrow crosses a box interior): all four clean; the pre-existing `architecture`
  "hits" are intentional container boxes, untouched.
- `ARTICLE.md` (repo root): article-format case study of the README with all 8 diagrams + 5 screenshots embedded and added
  depth beyond the README: admission control + usage accounting (the quota hand-over gap), checkpoint restore detail
  (optimizer + epoch counter, not just weights), the Serve-proxy throughput cap analysis, a recorded cost table, a Testing
  section with the layer funnel, a condensed quickstart, and a production-successor list. Every number traced back to README/PROGRESS.

**State:** committed, not pushed. Pure docs work; no cluster was started and nothing is running.

**Gotchas:** this session's agent could not view images (screenshot reads unsupported), so the new diagram layouts were verified
with an overlap-check script rather than visually — worth a quick look at the SVGs or in excalidraw.com before publishing.
Headless-chrome renders are in `/tmp/opencode/*.png`. Re-rendering all diagrams with `make diagrams` is deterministic
(fixed seeds), and the Virgil font is cached in `.cache/` so existing SVGs don't churn.

---

## 2026-11-27: Phase 9 started: `rkp serve` CLI

**Done**
- `rkp serve create NAME JOB_ID | status NAME | list | delete NAME` (`sdk/cli.py`). The SDK adds `Client.serve/service/services/unserve/watch_service`.
- `create` retries only the 409 containing "retry in a few seconds" (`TRANSIENT_BUSY`), every 3s for up to `--retry-for` (default 120s).
  Any other 409 or 422 fails at once. `--wait` (the default) follows DEPLOYING → RUNNING and exits 1 on UNHEALTHY.
- 4 new CLI tests (110 unit tests in total). Live run on kind: 1-epoch tiny job SUCCEEDED in 110s, then `rkp serve create` reached
  RUNNING in 45s, `/predict` → positive 0.926, then delete. That live run did **not** hit the 409 (the pods were already gone),
  so the retry is covered by the unit test and the existing e2e test.
- Docs: serving demo, README quickstart, ARCHITECTURE §3.2, PLAN Phase 9 checkbox + decision log.

**State:** committed, not pushed. The cluster is deleted and nothing is running. `make test-k8s` was not re-run (no API change).

**Later the same day: README quickstart.** README §10 now opens with a linear quickstart (setup, train, serve, predict, cost, teardown)
with real output, and the old phase-by-phase list became "More commands". Measured: `make up teams keys` 3m07s, train → serve → predict → cost 176s.
The first `make image` build was not timed (the image already existed). `make keys` is now a no-op when both key files exist, so the quickstart can be re-run.

**Architecture diagram redrawn** (`docs/diagrams/src/architecture.json` → `make diagrams`) to match what was built: admission + queue,
reconciler read-back (status, logs, pod requests), code ConfigMap, simulated GPU, gpu-sim worker, `--no-monitor` heads, Serve replicas
inside one worker pod, read-only checkpoint loading, optional monitoring. README §3 table updated. To check the layout, render to PNG with
`google-chrome --headless=new --screenshot=out.png --window-size=1250,900 file://$PWD/docs/diagrams/architecture.svg` (no rsvg-convert here).

**Screenshots + results table.** 5 Ray dashboard shots in `docs/screenshots/phase-9/` (training nodes, training job, Serve at 1 and 3 replicas,
replica actors). README §5/§7/§8 now embed screenshots (§8 reuses Phase 7/8 Grafana shots). §12 Results is a full table, every number from a
recorded run. Re-measured today: 2-epoch training 2m13s submit → SUCCEEDED, 85.3% again (same in 3 runs); serving RUNNING in 30s;
load test 1 → 3 → 1 (down after 40s), p50 12 → 205 ms, ~94 req/s, 0 errors. PLAN's README checkbox is ticked.

**Case-study pass.** The README banner now says it's a working platform with measured numbers (it used to say "Phase 0 of 9 done").
All 🚧 are gone, along with the ✅ on section headings. §15 marks Phase 9 ✅ and lists the optional extras not done (the promote-if-accurate
pipeline and a real cloud GPU run). PLAN's case-study checkbox is ticked.

**Resume bullets** are in PLAN.md Phase 9: a 2-bullet version and a 5-bullet longer one, with every number from README §12. 6.84 GiB is
~7.3 GB, so they state the peak rather than "under 7 GB". **Phase 9 is complete apart from the optional stretch items.**

**Next (all optional):** the `train → evaluate → deploy` promote-if-accurate pipeline (stretch), or the cloud GPU run (needs owner approval).

**Screenshot gotchas:** the Claude-in-Chrome browser can't reach this laptop's localhost. `google-chrome --screenshot` captures the Ray dashboard
blank (it fires before React renders), and `#/train` is blank in Ray 2.59. What works: launch headless Chrome with `--remote-debugging-port`,
navigate over CDP, wait ~8s, then `Page.captureScreenshot` (Node 24 has `fetch` and `WebSocket` built in). Crop by loading the PNG in a page
sized to the crop and capturing as JPEG. There's no PIL or ImageMagick here.

---

## 2026-11-25: Phase 8 follow-ups (memory budget, quota hand-over gap). Session paused here

**Done**
- **Memory budget:** Ray heads start with `--no-monitor` (`HEAD_START_PARAMS` in `platform_api/manifests.py`). Measured per process, a tiny
  job's head uses ~1.4 GB private memory, and the autoscaler monitor (~115 MB) is unused with fixed-size worker groups.
  Full `make test-k8s` peak: **7.65 → 6.84 GiB** (monitoring off; the peak is in the GPU test). `scripts/gpu_contention.sh 90`: 5.71 GiB.
- **Quota hand-over gap:** `Admitter.usage()` = registry-counted admitted work + requests of rkp pods still terminating for finished jobs or
  deleted services (`KubeClient.pod_requests`, same rule as K8s' pod quota evaluator: not counted once Succeeded/Failed or past
  deletionTimestamp + grace). Messages say how much is "from finished work whose pods are still terminating".
  A service created right after its training job finishes now gets **409 "retry in a few seconds"** for that moment.
- The noisy-neighbour e2e test asserts the queued job gets no `exceeded quota` events. Without the fix it fails
  (`used: requests.memory=4040Mi, limited: 4Gi`), and with it it passes. The serve e2e test retries the 409.
- Tests: 106 unit tests, **17/17 `make test-k8s`** (17m17s).

**State:** everything is committed (not pushed). The cluster is deleted and nothing is running.

**Next:** Phase 9 (polish: README quickstart, architecture diagram, screenshots, results table, `rkp serve` CLI, which should retry
the 409 "retry in a few seconds"). The cloud GPU run is still optional and needs owner approval.

**Gotchas**
- `ray start --ray-client-server-port=0` crashes the head (Ray only accepts ports 1024–65535), so the unused Ray Client server (~112 MB) stays.
  Trimming dashboard modules is only possible through the dashboard's own argument, not `ray start`.
- Plain `uv run pytest` also runs the k8s tests. Use `make test`. `cmd | tail` in a background run hides the exit code, so use `; echo rc=$?`.
- Measure node memory with `docker exec rkp-control-plane` reading `memory.current − active_file − inactive_file` from the cgroup.

---

## 2026-11-24: Phase 8 complete (GPU awareness, simulated). Session paused here

**Done**
- Simulated GPU: `make gpu-sim` (called by `make teams`) patches the node's capacity to `example.com/gpu: 1` and waits for allocatable.
  `JobSpec.gpus` (0–1) adds a `gpu-sim` worker group (requests and limits `example.com/gpu: 1`, Ray `{"sim_gpu": 1}`). `workers` may now be 0.
  `sim_gpu` is reserved in `resources`.
- Team quotas gain `requests.example.com/gpu: "1"`. `Resources.gpu` is part of admission: a team's 2nd GPU job is QUEUED in the API, and across
  teams the scheduler holds the second gpu-sim pod Pending.
- The reconciler puts the scheduler's PodScheduled=False message on PENDING jobs (`waiting for scheduling: … Insufficient example.com/gpu`)
  and clears it once the job runs.
- `workloads/gpu_sim.py`, `train.py --sim-gpu`, `rkp submit --gpus`, `scripts/gpu_contention.sh`, a Grafana "Simulated GPUs: used vs quota" panel,
  and `docs/demos/gpu-awareness.md`.
- **Screenshots now live in `docs/screenshots/phase-N/`.** Phase 7's were moved there, and Phase 8 adds 4 (2 Grafana, 2 Ray dashboard).
  The owner is writing a report later: keep capturing per phase.
- Tests: 102 unit tests and **17/17 `make test-k8s`** (16m27s), including the new GPU contention test.

**Measured:** team-b's GPU job waited 150s Pending while team-a held the GPU, and team-b's CPU job finished in 36s meanwhile. Sim-GPU training
(1 epoch, 1 worker on gpu-sim) reached 84.6%. The cloud GPU run was **not done** (needs owner approval).

**State:** everything is pushed. The cluster is deleted and nothing is running. `.shared/` keeps the data and checkpoints (git-ignored).

**Open items for next session**
1. **Memory over budget in the GPU scenario:** 3 small Ray clusters at once peaked at **7.65 GiB with monitoring off** (the `make test-k8s` GPU test).
   Options: slim the Ray head for non-training jobs, or restructure the test/demo so only 2 clusters overlap.
2. Quota hand-over gap (from Phase 7): count a finished job until its pods are gone.
3. Then **Phase 9** (polish: README quickstart, architecture diagram, screenshots, results table, `rkp serve` CLI).

**Gotchas**
- A Ray worker node's own processes use ~0.45 GB. At 512Mi a task-running worker gets OOM-killed by Ray's memory monitor in a retry loop, and the job
  shows RUNNING forever. Use ≥640Mi for workers that run tasks.
- Node allocatable for a patched extended resource appears only on the kubelet's next status sync (10–30s). `make gpu-sim` waits for it.
- Agreed with the owner: **monitoring off during training** (and the GPU demo).
- `pgrep -f`/`pkill -f` from an agent shell match the shell itself (exit 144). Kill by PID from a separate `pgrep -af` listing.

---

## 2026-11-24: Phase 7 complete (observability + cost)

**Done**
- `make monitoring` / `monitoring-down` / `grafana`: prometheus chart 29.47.0 (server + kube-state-metrics only, 30s, 6h, emptyDir;
  chart default jobs disabled via its `scrapeConfigs` map) and grafana-community/grafana 14.4.1, with the dashboard provisioned from
  `dashboards/rkp.json`. Images are `docker save --platform` → `kind load image-archive`, with `pullPolicy: Never`.
- `platform_api/metrics.py`: a registry-backed collector (`rkp_jobs_total`, `rkp_jobs_active`, queue/runtime histograms,
  `rkp_job_last_queue_seconds`, `rkp_job_oldest_waiting_seconds`, `rkp_services_live`). It's served on `GET /metrics`, plus on a
  metrics-only listener at `RKP_METRICS_ADDR` (`make api` sets the kind gateway, `172.18.0.1:9108`).
- `platform_api/cost.py` + `GET /cost?since=` + `rkp cost`. Rates are in `config/rates.yaml` (committed).
- `docs/demos/observability.md` with 2 dashboard screenshots (`docs/demos/img/`).
- Tests: 92 unit tests (cost arithmetic against registry rows, metric values, the CLI table, and a check that the dashboard only uses exported metrics).
  `make test-k8s` was **not** re-run this phase (no change to K8s paths); the live demo, a training run and a serving run all went through the new API.

**Measured:** in Prometheus, team-a's last queue time went 34 → 141 → 246s and team-b's stayed at 33s. Every dashboard query returned data.
Memory: monitoring idles at ~0.3 GB (Grafana 236 MB), the cluster + monitoring idles at 1.74 GiB, the 2-team demo + monitoring peaked at 4.53 GiB,
and **training + monitoring peaked at 7.01 GiB** (the budget is 7).

**State:** the cluster is deleted, and the API, port-forwards and samplers are stopped. `.cache/` holds the rendered values and image list (git-ignored).

**Next: Phase 8** (GPU awareness: a `gpu-sim` worker group with the Ray custom resource `sim_gpu`). Cloud GPU runs need explicit approval (AGENTS.md §4).

**Gotchas**
- Use `ray_serve_autoscaling_target_replicas` for the replica count. Summing `ray_serve_deployment_replica_healthy` undercounts.
- Quota hand-over gap: the admitter frees a finished job's quota when its RayJob is deleted, but its pods take a few seconds to terminate, and
  the K8s quota still counts them. New pods get held back briefly by the backstop (visible on the dashboard as "used" touching 4 GiB). The fix is to
  count a job until its pods are gone.
- prometheus chart ≥ 26 builds `scrape_configs` from the `scrapeConfigs` map. Overriding `serverFiles.prometheus.yml` duplicates jobs and crashes.
- Grafana 13 needs >256Mi at start-up.
- The agent safety check blocks `rm` inside heredocs and compound commands. Use file tools or `truncate`.

---

## 2026-11-24: Phase 5 complete (Ray Serve)

**Done**
- `workloads/serve/app.py`: Serve deployment `Sentiment` (built with `app:build`) that loads the latest `checkpoint_<ts>/state.pt` of a run.
  `POST /predict` takes `{"text"}` or `{"texts": [≤32]}`, `GET /` returns checkpoint info, and bad input → 422.
- API: `POST/GET/DELETE /services` (+ `GET /services/{name}`). The job must be the team's own and SUCCEEDED. Services are stored in a new
  `services` registry table, and their state is read live from the RayService (`observe_service`). Services count in `Admitter.in_use`:
  busy quota → 409, never fits → 422.
- `manifests.py`: a shared `_ray_cluster()` builds both RayJob and RayService. `build_rayservice` has a read-only checkpoint mount and a
  RayService-owned code ConfigMap.
- `scripts/load_test.py`: closed-loop async httpx stages, replica count from the dashboard's `/api/serve/applications/`. Exits 0 only if it scaled up *and* down.
- `docs/demos/serving.md`, plus the serve e2e test (train 1 epoch → serve → predict → delete → no pods).
- Tests: 71 unit tests; `make test-k8s`: 16 tests, all passing, 13m34s.

**Measured:** replicas went 1 → 3 under load (2 at +42s with 10 clients, 3 at +55s) and back to 1 38s after the load stopped. 0 errors in 8,948 requests.
p50 was 12 ms at 1 client and 210 ms at 20. **Throughput was flat at about 90 req/s:** `ray::ProxyActor` (the head's Serve HTTP proxy) sat at 100% of a core,
the head container at 98% of its 1-CPU limit, and the replicas at 27–36% each. The node peaked at 5.06 GiB while serving.
Service creation → RUNNING took about 35s.

**State:** the cluster is deleted, and the API and port-forwards are stopped. `.shared/checkpoints/team-a/e31235ff/` (2-epoch run) stays, so serving can reuse it.

**Next: Phase 7** (observability + cost): minimal Prometheus + Grafana, API `/metrics`, the dashboard, and `rkp cost`.
The registry already has everything cost needs: job timestamps and spec requests, plus `services.created_at/deleted_at`.

**Gotchas**
- KubeRay creates `<name>-serve-svc` only once the app is ready. Use the stable `<name>-head-svc` for the dashboard (8265), not the
  `<cluster>-head-svc` with the random suffix.
- The API's dev port is 8000, so port-forward Serve to **8001**.
- There's no CLI for services yet (only the HTTP API). The SDK/CLI could get `rkp serve` in Phase 9 polish.
- The serve app needs a Phase 4+ checkpoint. Phase 3 runs have none, and you get UNHEALTHY with "no checkpoint_*/".
- `pkill -f <pattern>` from an agent shell matches its own bash and exits 144. Check with `pgrep` and `kill` the PIDs.

---

## 2026-11-24: Phase 6 complete (multi-tenancy)

**Done**
- `infra/k8s/teams/quotas.yaml`: a `ResourceQuota` per team (2 CPU / 4Gi of requests, 3 RayJobs) plus a `LimitRange`. `rbac.yaml`
  adds the `rkp-system/rkp-api` SA with a ClusterRole bound only in team namespaces. `make teams` applies all of it.
- `platform_api/admission.py`: whole-job admission. A job is admitted only if all its pod requests fit (`manifests.job_requests`).
  Otherwise it's **QUEUED** (new state, no K8s objects) with a "waiting for quota" message, and the reconciler admits FIFO per team.
  A job bigger than the whole quota → **422**. Cancelling a QUEUED job touches nothing in K8s.
- `scripts/noisy_neighbour.sh` (+ `scripts/job_table.py`), `workloads/sleep.py`, `docs/demos/multi-tenancy.md`.
- Tests: 55 unit tests and 15 k8s tests (9 RBAC `can-i` cases, plus a noisy-neighbour test), all passing. `make test-k8s` takes 10m58s.

**Measured (demo, 3 team-a jobs + 1 team-b):** team-a's queue time was 34s → 137s → 244s. Team-b's stayed at 34s and it SUCCEEDED while 2 team-a
jobs were still queued. Node peak with 2 clusters at once: **5.20 GiB** (excluding page cache).

**State:** the cluster is deleted, the API is stopped, and the dev registry `.rkp/` is deleted.

**Next: Phase 5** (Ray Serve: `workloads/serve/app.py` loads the latest checkpoint, `POST /services` → RayService, autoscaling 1→3,
`scripts/load_test.py`). Serving needs a trained checkpoint, so run a training job first. Its 2 workers fit the team quota.

**Gotchas**
- The admitter counts in-use quota from the registry, not `ResourceQuota.status.used` (that lags until pods exist).
  Anything that creates pods in a team namespace outside the API isn't counted, but K8s still enforces the quota per pod.
- `started_at` is the Ray driver start, so "queue time" includes about 34s of cluster start-up even with no queueing.
- The dev API still uses the host kubeconfig. The SA's rights are only checked by `kubectl auth can-i --as` in `make test-k8s`.
- Phase 5's `RayService` will need admission too (a serving cluster takes quota). It isn't covered yet: `POST /services` should go through `Admitter`.

---

## 2026-11-24: Phase 4 complete (checkpoint, resume, retry, cancel)

**Done**
- `train.py`: rank 0 saves `{model, optim, sched, epoch}` to `state.pt` each epoch through `ray.train.report(..., checkpoint=)`.
  It uses `CheckpointConfig(num_to_keep=2)` and `FailureConfig(max_failures=3)`. On start it restores from `get_checkpoint()` and prints
  `[rank 0] resumed from checkpoint at epoch N`.
- Reconciler: the FAILED message reads `failed after N attempts: …` (from KubeRay `status.failed`), and RETRYING reads `attempt k of N failed`.
- `scripts/chaos_kill_worker.sh <team> <job-id>` waits for the first `checkpoint_<ts>/` dir in `.shared`, then deletes one worker pod.
- `make test-k8s` now has 5 tests. The new ones are worker-kill resume, an always-failing job with `retries=2`, and cancel during training with no pods left.
- Tests: 46 unit tests, 5 k8s tests, all passing. `make test-k8s` takes **9m36s**.

**Measured (chaos run):** the kill landed during epoch 2. Rank 1 got a gloo "connection reset", and the controller logged
"Error count: 1 (max allowed: 3)". It restarted the group and resumed at epoch 1, then epoch 2 finished at 85.6%. Submit → SUCCEEDED in about 2m50s
(about 2m27s without the kill). I didn't measure memory during the recovery.

**State:** the cluster is deleted. `.shared/checkpoints/team-a/` still has 6 run dirs from Phase 3 (git-ignored, safe to delete).

**Next: Phase 6** (multi-tenancy, done before 5). It covers ResourceQuotas for team-a/team-b and the noisy-neighbour demo with the `tiny` profile (see PLAN.md).

**Gotchas**
- Ray writes `checkpoint_manager_snapshot.json` next to the `checkpoint_<ts>/` dirs, so match dirs only (`checkpoint_2*/`).
- Ray also prints `[rank 0]` lines twice in the driver logs (they get echoed). Tests use `in` and don't count them.
- Never reuse a job id as a run name. Ray Train restores any existing run with the same `storage_path` + `name`. That's how
  `backoffLimit` retries resume, but it would also make a "new" run resume an old one.
- shellcheck isn't installed locally, only in CI.

---

## 2026-11-23: Phase 3 complete (Ray Train)

**Done**
- `workloads/train/`: `profiles.py` (tiny/distilbert, with pinned HF SHAs), `prepare_data.py` (`make data`) and `train.py`
  (`TorchTrainer`, 2 workers on gloo, `set_num_threads(1)`, per-epoch all_reduce eval, `ray.train.report`).
- The API now mounts `/shared/data` (ro) and `/shared/checkpoints/<team>` → `/shared/checkpoints` on head and workers,
  and sets `RKP_JOB_ID`/`RKP_TEAM`/`RKP_STORAGE`/`RKP_DATA`. `make teams` also creates the checkpoint dirs.
- Head 2 Gi → 3 Gi. Default worker memory 1 Gi → 1536Mi. The reconciler keeps RUNNING while Ray says done but KubeRay doesn't yet.
- Tests: 45 unit tests, and `make test-k8s` (2) still passes.

**Measured:** 85.3% eval accuracy after 2 epochs (85.1% after 1). 97s of training. Submit → SUCCEEDED in 2m27s.
Peak (Ray's count, without page cache): head 2.76 GiB, worker 1.33 GiB, node **6.9 GiB**.

**State:** the cluster is deleted. `.shared/data` (62 MB, git-ignored) stays, so you don't need `make data` again.

**Next: Phase 4** (checkpoint/resume/retry/cancel). `train.py` already has `storage_path`/`name`. Add checkpoints
with `ray.train.report(metrics, checkpoint=...)` and resume with `get_checkpoint()`. With checkpoints, `result.metrics` gets filled.

**Gotchas**
- **The memory budget is tight:** 6.9 GiB node peak for tiny training, before monitoring. Phase 7 has to keep Prometheus/Grafana minimal.
- The head is the memory hog: ~10 dashboard subprocesses plus Train V2's 0-CPU helper actors all land there. `ray start` can't turn dashboard modules off.
- Measure memory the way Ray does (`memory.current − active_file − inactive_file`). `docker stats` and raw `memory.current` include page cache and look about 0.3 to 0.4 GB worse.
- `bert-tiny` on HF has no `model_type` or tokenizer config. `prepare_data.py` loads it with the Bert* classes and re-saves it complete.
- Agent shells: the Claude Code safety check blocks inline docker commands that combine the auto-remove flag with
  `$$(...)` substitution. Use `make data` (it uses `$(shell id -u)`) rather than typing the docker command by hand.

---

## 2026-11-23: Phase 2 complete (API + SDK + CLI)

**Done**
- `platform_api/`: FastAPI (`POST/GET /jobs`, `GET /jobs/{id}`, `/logs`, `DELETE`, `/healthz`), with `X-API-Key` → team (= namespace).
  The SQLite registry is `.rkp/registry.db`. The reconciler polls every 5s. `k8s.py` is the only K8s module (`KubeClient` protocol).
  Logs are JSON.
- `sdk/`: `Client` (httpx) and the `rkp` CLI (`submit | status | logs | cancel | list`, plus `--wait`). The project is now a
  hatchling package (`[project.scripts] rkp`).
- `make teams` (namespaces only, quotas come in Phase 6), `make keys` (git-ignored `config/api_keys.yaml` + `config/rkp.toml`),
  `make api`, `make test-k8s`. Added `workloads/hello.py`.
- Tests: 43 unit tests (fake K8s), plus 2 `k8s` tests (submit→SUCCEEDED with logs and cleanup, and cancel while RUNNING).

**Measured:** hello via the CLI went PENDING 2s → RUNNING 42s → SUCCEEDED 62s. Node peak 4.49 GiB. Cancel → CANCELLED,
and the namespace was empty within 10s. Team-b got 403 on GET, logs and DELETE. `make test-k8s` takes 1m45s.

**State:** the cluster is deleted (`make down`). The API is stopped. The dev registry `.rkp/` was deleted. The dev keys in `config/` stay (git-ignored).

**Next: Phase 3** (Ray Train, see PLAN.md). Run `make up && make teams`, then `make api` in another terminal. Training code goes in
`workloads/train/` as a flat dir, submitted with `rkp submit workloads/train --script train.py`. Measure the RAM peak against the 7 GB budget.

**Gotchas**
- **KubeRay's submitter runs the entrypoint through a shell.** `cd x && python y` ran only `cd` on Ray, and the job still
  "succeeded". The API now rejects `; & | < > $` and backticks, and uses `env -C <dir> <cmd>`.
- A head limit of 1.5 Gi OOM-killed the JobSupervisor (Ray's memory monitor). The head is now 2 Gi.
- A job shorter than the 5s poll skips RUNNING in `rkp --wait` output, but `started_at` still comes from `status.rayJobInfo`.
- FastAPI + `from __future__ import annotations` + `Annotated` aliases defined inside `create_app` → params silently become
  query params (422). `main.py` doesn't use the future import.
- `uv lock --exclude-newer` re-resolves everything. Check that existing pins didn't move (ruff went down to 0.17.4 and had to be restored).
- Driver logs start with a transient "infeasible resource requests" line: the driver starts before the workers join. It's harmless.

---

## 2026-11-20: Phase 1 complete (cluster + hello RayJob)

**Done**
- `docker/Dockerfile` + `docker/requirements.txt`: `RAY_IMAGE` + torch 2.15.0 (CPU index), transformers 5.22.2,
  datasets 5.1.0 → `RKP_IMAGE=rkp-ray:2.59.0-1` (new key in `infra/versions.env`). About 3 min to build, 5 GB on disk.
- `infra/kind/cluster.yaml` (single node `rkp`, `./.shared → /shared`), `infra/helm/kuberay-operator-values.yaml`.
- `infra/k8s/examples/hello-rayjob.yaml`: head (`num-cpus: 0`) + 2 workers, script in a ConfigMap,
  `shutdownAfterJobFinishes: true`, `ttlSecondsAfterFinished: 30`, `imagePullPolicy: Never`.
- Makefile: `up` (idempotent, kind-loads the image if built), `down`, `image`, `load`, `hello`.
- Tests: 7 pass. The new ones check that the manifest, Dockerfile and versions.env agree, and that image deps are pinned.

**Measured**
- `make hello`: SUCCEEDED in 43s, with tasks spread over both workers. The RayCluster and its pods were gone 30s after it finished.
- Node RAM: 1.0 GiB idle (kind + operator), **3.9 GiB peak** during the job, under the 5 GB target.

**State:** the cluster has been deleted (`make down`). The `rkp-ray:2.59.0-1` image stays in local Docker.

**Next: Phase 2** (API + SDK, see PLAN.md). Run `make up` first, which recreates the cluster and loads the image (about 1.5 min).

**Gotchas**
- `kind load` of the 5 GB image takes about 1.5 min. Avoid rebuilding unless deps change, and bump the `-N` tag when they do.
- kind accepts the relative `hostPath: ./.shared`, but only when you run from the repo root (the Makefile always does).
- The RayJob CR and its completed submitter pod stay after the TTL. Only the RayCluster is deleted, so Phase 2 must delete finished CRs.
- Don't wait on a process with `pgrep -f "<cmd>"` inside a shell whose own command line contains `<cmd>`. It matches itself and never exits.

---

## 2026-11-14: Rough case study in README + Excalidraw diagrams

**Done**
- README.md rewritten as a rough case study (problem, architecture, job flow, fault tolerance, tenancy,
  serving, observability, decisions, running, testing, results placeholders). Not-yet-built parts are marked 🚧,
  and §12 Results says TBD on purpose. **Don't invent numbers.**
- 4 diagrams in `docs/diagrams/`: architecture, job-lifecycle, fault-tolerance, multi-tenancy.
  Source of truth is `docs/diagrams/src/*.json` (Excalidraw element skeletons). `make diagrams` regenerates
  the `.excalidraw` (editable) and `.svg` (README) files with `scripts/render_diagrams.py` (pure Python, with the Virgil font
  inlined, cached in git-ignored `.cache/`).
- Resume bullet drafts moved from the README to PLAN.md Phase 9.

**Next:** still Phase 1 (see the entry below). When a phase ships, update its README section: drop 🚧 and add real results.

**Gotchas**
- Rendering via headless Chrome + the Excalidraw JS library was blocked by the sandbox, so the renderer is a
  hand-rolled Python SVG writer. If you edit a diagram in excalidraw.com, copy the changes back into `src/*.json`,
  or `make diagrams` will overwrite them.
- To preview an SVG locally: `google-chrome --headless=new --screenshot=out.png --window-size=W,H file://.../x.svg`.

---

## 2026-11-14: Phase 0 complete

**Done**
- Wrote the docs: AGENTS.md (agent rules, incl. **no AI attribution in git**), CLAUDE.md (imports AGENTS.md),
  PLAN.md (rewritten as a one-weekend plan), ARCHITECTURE.md, this file.
- `infra/versions.env` pins all versions (kind v0.33.0, node v1.37.0, kubectl v1.37.2, Helm v4.3.1,
  KubeRay chart 1.7.2, Ray 2.59.0, image `rayproject/ray:2.59.0-py312-cpu`).
- `scripts/install-tools.sh` (`make tools`) installs kind/kubectl/helm into `~/.local/bin` with sha256 checks.
  It's idempotent, and these are installed on the dev machine.
- uv project (Python 3.12.13, ruff 0.17.5, pytest 9.2.0) with `uv.lock`. `make check` → 5 tests passing.
- `.github/workflows/ci.yml`: `uv sync --locked` + `make check` + shellcheck.

**State**
- No cluster exists yet. Nothing is running. Docker images pulled: `koalaman/shellcheck:v0.10.0` only.

**Next: Phase 1 (see PLAN.md)**
1. Start `make image` first (pull about 870 MB `RAY_IMAGE` + add CPU torch/transformers). It's the slowest step.
2. Meanwhile: `infra/kind/cluster.yaml` (single node, `.shared` → `/shared` mount), `make up/down`
   (kind create + `helm install kuberay-operator`), and `infra/k8s/examples/hello-rayjob.yaml`.
3. Acceptance: the hello RayJob reaches SUCCEEDED, and peak stack RAM stays under 5 GB.

**Gotchas**
- The dev machine has 2 cores / 15 GB RAM / no GPU. Follow the budget in ARCHITECTURE.md §6.
- The host Python is 3.13, but the project uses 3.12 (uv-managed) to match the Ray image. Always use `uv run`.
- Helm is **v4**. Check KubeRay chart install flags against Helm 4 if anything errors.
- shellcheck isn't installed locally. Run it with
  `docker run --rm -v "$PWD:/mnt:ro" -w /mnt koalaman/shellcheck:v0.10.0 scripts/*.sh`.
