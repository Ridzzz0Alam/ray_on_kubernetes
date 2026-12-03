# Single Ray runtime image for training and serving.
# RAY_IMAGE default mirrors infra/versions.env; `make image` always passes it explicitly.
# Built by `make image`, then side-loaded into kind; pods never pull at start.
#
# CPU (default): torch from the CPU-only index, which avoids ~2 GB of CUDA wheels.
# GPU (`make image-gpu`): a CUDA base image and TORCH_INDEX="" so torch comes from PyPI,
# whose Linux wheel bundles CUDA 13 libraries.
ARG RAY_IMAGE=rayproject/ray:2.59.0-py312-cpu
FROM ${RAY_IMAGE}
ARG TORCH_INDEX=https://download.pytorch.org/whl/cpu

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir \
        ${TORCH_INDEX:+--extra-index-url "$TORCH_INDEX"} \
        -r /tmp/requirements.txt \
    && python -c "import torch, transformers, datasets; print(torch.__version__, torch.version.cuda, transformers.__version__, datasets.__version__)"
