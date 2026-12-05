#!/usr/bin/env bash
# Run ON the GPU instance, from the repo root: turn it into a one-node rkp platform with a
# real GPU. Everything here dies with the instance; nothing else in AWS is touched.
#   k3s (NVIDIA as the default container runtime) + NVIDIA device plugin + KubeRay,
#   the CUDA image, the tiny dataset, teams with nvidia.com/gpu quotas, dev API keys.
# Ends with a smoke pod proving torch sees the GPU through Kubernetes. ~15-20 min.
set -euo pipefail
self="$(readlink -f "$0")"
cd "$(dirname "$self")/../.."
# shellcheck source=../../infra/versions.env
source infra/versions.env
export PATH="$HOME/.local/bin:$PATH"
KUBECTX=default # k3s' kubeconfig context
step() { echo; echo "== $*"; }

# Docker comes with the AMI; re-run under the docker group if this login isn't in it yet.
if ! docker info >/dev/null 2>&1; then
    sudo usermod -aG docker "$USER"
    exec sg docker -c "$self"
fi

step "NVIDIA driver (torch 2.15 = CUDA 13 needs >= 580)"
driver=$(nvidia-smi --query-gpu=driver_version --format=csv,noheader | head -1)
nvidia-smi --query-gpu=name,memory.total --format=csv,noheader
echo "driver $driver"
if ((${driver%%.*} < 580)); then
    echo "driver too old for CUDA 13: use a newer AMI (cloud.env AMI_ID)" >&2
    exit 1
fi

step "docker's image store -> the instance-store NVMe (the CUDA build doesn't fit next to the AMI on the root disk)"
# The DLAMI uses ~50 GB of the 100 GB root disk, and building the CUDA image needs ~30 GB in docker's containerd
# store on top of the k3s import: the first run died with "no space left on device". g4dn/g6 come with a local
# NVMe disk (125/250 GB) that the AMI mounts at /opt/dlami/nvme and nothing uses. It's wiped when the instance
# stops, which doesn't matter here: the instance only lives for this one session.
nvme=/opt/dlami/nvme
if mountpoint -q "$nvme" && ! mountpoint -q /var/lib/containerd; then
    sudo systemctl stop docker docker.socket containerd
    # Nothing worth keeping on a fresh instance (or a half-built image). BuildKit's cache goes too: it would
    # point at layers that no longer exist ("content digest ... not found").
    sudo rm -rf /var/lib/containerd /var/lib/docker/buildkit
    sudo mkdir -p /var/lib/containerd "$nvme/containerd"
    sudo mount --bind "$nvme/containerd" /var/lib/containerd
    sudo systemctl start containerd docker
fi
df -h --output=target,size,avail / /var/lib/containerd

step "k3s $K3S_VERSION (NVIDIA default runtime: the device plugin and GPU pods need it)"
if ! command -v k3s >/dev/null; then
    # k3s detects the AMI's nvidia-container-runtime and registers it; --default-runtime makes
    # every pod use it, so the platform's manifests need no runtimeClassName.
    curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION="$K3S_VERSION" sh -s - \
        --default-runtime nvidia --disable traefik --write-kubeconfig-mode 644
fi
mkdir -p ~/.kube
cp /etc/rancher/k3s/k3s.yaml ~/.kube/config
until kubectl --context $KUBECTX get node -o name 2>/dev/null | grep -q node; do sleep 2; done
kubectl --context $KUBECTX wait node --all --for=condition=Ready --timeout=120s

step "tools: kubectl/helm ($KUBECTL_VERSION/$HELM_VERSION), uv $UV_VERSION"
make tools
command -v uv >/dev/null || curl -LsSf "https://astral.sh/uv/$UV_VERSION/install.sh" | sh
uv sync --frozen

step "/shared = ./.shared (kind mounts it the same way; pods use hostPath /shared/...)"
mkdir -p .shared
sudo mkdir -p /shared
mountpoint -q /shared || sudo mount --bind "$PWD/.shared" /shared

step "NVIDIA device plugin $NVIDIA_DEVICE_PLUGIN_VERSION"
kubectl --context $KUBECTX apply -f \
    "https://raw.githubusercontent.com/NVIDIA/k8s-device-plugin/$NVIDIA_DEVICE_PLUGIN_VERSION/deployments/static/nvidia-device-plugin.yml"
timeout 180 bash -c "until [ \"\$(kubectl --context $KUBECTX get node -o jsonpath='{.items[0].status.allocatable.nvidia\.com/gpu}')\" = 1 ]; do sleep 3; done"
echo "allocatable nvidia.com/gpu: 1"

step "KubeRay operator $KUBERAY_CHART_VERSION"
make operator KUBECTX=$KUBECTX

step "CUDA image $RKP_GPU_IMAGE -> k3s containerd"
make image-gpu
docker save "$RKP_GPU_IMAGE" | sudo k3s ctr images import -

step "tiny dataset + model weights"
make data RKP_IMAGE="$RKP_GPU_IMAGE"

step "teams (nvidia.com/gpu quotas) + dev API keys"
make teams KUBECTX=$KUBECTX RKP_GPU=nvidia
[[ -f config/api_keys.yaml ]] || make keys

step "smoke test: torch sees the GPU inside a pod"
kubectl --context $KUBECTX delete pod gpu-smoke --ignore-not-found >/dev/null
kubectl --context $KUBECTX run gpu-smoke --restart=Never --image="$RKP_GPU_IMAGE" \
    --image-pull-policy=Never \
    --overrides='{"spec":{"containers":[{"name":"gpu-smoke","image":"'"$RKP_GPU_IMAGE"'","imagePullPolicy":"Never","resources":{"limits":{"nvidia.com/gpu":"1"}},"command":["python","-c","import torch; assert torch.cuda.is_available(), \"no CUDA\"; print(torch.__version__, \"CUDA\", torch.version.cuda, torch.cuda.get_device_name(0), \"sm_%d%d\" % torch.cuda.get_device_capability(0), \"arch list:\", torch.cuda.get_arch_list()); x = torch.randn(1024, 1024, device=\"cuda\"); print(\"matmul on GPU, sum:\", float((x @ x).sum()))"]}]}}'
kubectl --context $KUBECTX wait pod/gpu-smoke --for=jsonpath='{.status.phase}'=Succeeded --timeout=300s \
    || { kubectl --context $KUBECTX logs gpu-smoke; exit 1; }
kubectl --context $KUBECTX logs gpu-smoke
kubectl --context $KUBECTX delete pod gpu-smoke >/dev/null

cat <<'EOF'

Bootstrap done. Run the job: docs/demos/cloud-gpu.md
EOF
