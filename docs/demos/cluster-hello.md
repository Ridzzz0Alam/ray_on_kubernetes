# Demo: a local cluster and a hello-world RayJob (Phase 1)

A single-node **kind** cluster with the **KubeRay** operator runs a trivial Ray script on two worker pods, then
cleans up after itself. It proves the base layer the rest of the platform builds on: the image, the operator, the
shared hostPath mount and the RayJob lifecycle all work on a 2-core laptop.

Recorded 2026-11-20 on the dev laptop (i7-7500U 2 cores / 4 threads, 15 GB RAM, no GPU; kind v0.33.0 with node
image v1.37.0, KubeRay 1.7.2, Ray 2.59.0).

## How it works

- [`infra/kind/cluster.yaml`](../../infra/kind/cluster.yaml): **one** node named `rkp`, with the repo's `./.shared`
  mounted at `/shared`. Later phases keep data and checkpoints there, so they survive pod restarts and are visible
  on the host.
- `make up` creates the cluster, installs the KubeRay operator with the pinned Helm chart and low resource
  requests ([`infra/helm/kuberay-operator-values.yaml`](../../infra/helm/kuberay-operator-values.yaml)), and kind-loads
  the Ray image if it's built. It's idempotent.
- One runtime image for everything, `rkp-ray:2.59.0-1`: `rayproject/ray:2.59.0-py312-cpu` plus CPU torch 2.15.0,
  transformers and datasets ([`docker/Dockerfile`](../../docker/Dockerfile)). It's built once (~3 min, 5 GB) and
  side-loaded with `kind load`. Pods use `imagePullPolicy: Never`, so nothing is pulled at pod start.
- [`infra/k8s/examples/hello-rayjob.yaml`](../../infra/k8s/examples/hello-rayjob.yaml): a head (`num-cpus: 0`, so no
  tasks land on it) and 2 workers with 1 Ray CPU each. The script comes from a ConfigMap. `shutdownAfterJobFinishes:
  true` and `ttlSecondsAfterFinished: 30` make KubeRay delete the RayCluster once the job ends.

## Run it

```bash
make tools              # once: pinned kind/kubectl/helm into ~/.local/bin, sha256-checked
make image              # once: build rkp-ray:2.59.0-1 (~3 min)
make up                 # kind cluster + KubeRay operator, kind-loads the image (~1.5 min for the load)
make hello              # kubectl apply the hello RayJob and wait for SUCCEEDED (10 min timeout)
kubectl get rayjob hello -w            # optional: watch jobDeploymentStatus → Complete, jobStatus → SUCCEEDED
make down               # delete the cluster when you're done
```

## Recorded results

| Check | Result |
|---|---|
| `make hello` | **SUCCEEDED in 43s**, with its 4 tasks spread over both worker pods |
| Clean-up | The RayCluster and its pods were gone **30s** after the job finished (`ttlSecondsAfterFinished`) |
| Node RAM, idle (kind + operator) | **1.0 GiB** |
| Node RAM, peak during the job | **3.9 GiB**, under the 5 GB target for this phase (`docker stats`) |
| Unit tests | 7 passing; the new ones check that the manifest, Dockerfile and `infra/versions.env` agree and that image deps are pinned |

The same hello script, submitted through the platform API instead of `kubectl`, is shown in
[api-sdk.md](api-sdk.md).

## What it showed

- **Only the RayCluster is cleaned up.** After the TTL, the RayJob object and its completed submitter pod stay
  behind. That's why the Phase 2 API deletes finished RayJobs itself once it has copied the logs.
- **Image size drives start-up.** `kind load` of the 5 GB image takes about 1.5 min, so the image is only rebuilt
  when dependencies change, and its `-N` tag is bumped when they do.
- kind accepts the relative `hostPath: ./.shared` only when run from the repo root. The Makefile always does that.
