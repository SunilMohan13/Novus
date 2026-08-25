# syntax=docker/dockerfile:1.7
# PDF Processing Service Dockerfile
#
# Built on novus-python-ai-base for CPU-only torch. This was the largest image in
# the platform at 11.6GB, and the single biggest contributor was the CUDA torch
# wheel: Docling's layout and TableFormer models run on CPU here, but
# `torch==2.13.0` from PyPI brought a 2.9GB nvidia/ tree and a 652MB triton/ tree
# with it. See services/base/Dockerfile.ai.
#
# Model weights are no longer baked in. They are fetched once onto the shared
# novus_model_cache volume by the model-warmer service, which starts before this
# one. This keeps the property the original bake was introduced to get -- model
# loading is a local file read, with no cold-start race between workers behind an
# fcntl lock -- without every copy of the image carrying ~500MB of weights, and
# without re-downloading them when the container is replaced.
ARG AI_BASE_IMAGE=novus-python-ai-base:1.0

FROM ${AI_BASE_IMAGE} AS builder

WORKDIR /app

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# Build-only system packages. The -dev headers (libjpeg, libpng, libtiff,
# libfontconfig1) are needed to compile image-handling extensions and have no
# runtime role; they stay in this stage. The runtime stage below installs only the
# shared libraries and CLI tools the service actually executes.
RUN apt-get update && apt-get install -y --no-install-recommends \
    -o Acquire::Retries=5 -o Acquire::http::Timeout=60 \
    ca-certificates \
    g++ \
    gcc \
    libfontconfig1-dev \
    libjpeg-dev \
    libpng-dev \
    libtiff-dev \
    openssl \
    && rm -rf /var/lib/apt/lists/*

# Trust the network's TLS-inspection CA, if there is one. This build downloads
# packages that fail verification wherever a proxy re-signs TLS.
# See scripts/install-extra-ca.sh and certs/README.md.
COPY certs/ /tmp/extra-ca/
COPY scripts/install-extra-ca.sh /usr/local/bin/install-extra-ca
RUN install-extra-ca system

# This service builds into a virtualenv rather than a --prefix tree like the
# others, because the OpenCV de-duplication below relies on `pip uninstall`, and
# pip can only uninstall from the environment it is running against -- it has no
# --prefix equivalent. --system-site-packages lets the venv see torch from the base
# image, so torch is not reinstalled into the venv and stays in the shared layer.
RUN python -m venv --system-site-packages /opt/venv
ENV PATH="/opt/venv/bin:${PATH}"

COPY services/shared/ /app/shared/
COPY services/pdf-processing-service/requirements.txt .
#
# Leave exactly one OpenCV distribution installed. requirements.txt pins the headless
# build, but rapidocr — pulled in by docling and never used here, since OCR runs through
# the tesseract CLI — depends on the full opencv-python. Both ship the same `cv2` module,
# so the second install silently wins, and the full build needs libGL.so.1, which a
# headless image has no reason to carry. The symptom is an ImportError from inside
# TableFormer's predictor, i.e. every document containing a table fails.
RUN pip install --no-cache-dir -r requirements.txt \
    && pip install --no-cache-dir -e /app/shared/ \
    && headless="$(grep -E '^opencv-python-headless==' requirements.txt)" \
    && test -n "$headless" \
    && pip uninstall -y opencv-python opencv-python-headless \
    && pip install --no-cache-dir "$headless" \
    && python -c "import cv2; print('cv2', cv2.__version__, 'from', cv2.__file__)" \
    && find /opt/venv -type d -name "__pycache__" -prune -exec rm -rf {} + \
    && find /opt/venv -type f -name "*.pyc" -delete


FROM ${AI_BASE_IMAGE}

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1

# Runtime system dependencies only.
#
# tesseract-ocr is the OCR engine: Docling drives it through the CLI, which is why
# no Python OCR package is installed. poppler-utils and libglib2.0-0 are likewise
# executed/loaded at runtime.
#
# No curl: this service's healthcheck is `python -m app.healthcheck`, in both the
# image and compose.
#
# g++ IS required at runtime, and this is the one place a build tool legitimately
# belongs in a runtime stage. Docling enables torch.compile on its layout and
# TableFormer models by default (settings.inference.compile_torch_models), and
# torch._inductor shells out to a C++ compiler to build the fused kernels on first
# inference. Without it every conversion fails with:
#
#     InvalidCxxCompiler: No working C++ compiler found in
#     torch._inductor.config.cpp.cxx: (None, 'g++')
#
# The alternative -- setting DOCLING_INFERENCE_COMPILE_TORCH_MODELS=false -- would
# save ~200MB but silently make inference slower than the image this replaces, so it
# is not done here. If a deployment prefers the smaller image over compiled kernels,
# that variable is the supported way to make the trade, and g++ can then be dropped.
#
# libgl1-mesa-dri is deliberately absent. It pulled in mesa-libgallium, libllvm19 and
# mesa-vulkan-drivers — ~50MB of GPU drivers that this image never loads, since OpenCV
# is the headless build and OCR runs through the tesseract CLI. It does not even provide
# libGL.so.1 (that is libgl1). The symptom was builds failing on an apt fetch timeout
# for mesa-vulkan-drivers.
#
# --no-install-recommends keeps the same set from dragging in gnupg, binutils docs,
# manpages and bash-completion, and the retry/timeout options make a slow mirror retry
# instead of aborting the whole layer.
RUN apt-get update && apt-get install -y --no-install-recommends \
    -o Acquire::Retries=5 -o Acquire::http::Timeout=60 \
    ca-certificates \
    g++ \
    libglib2.0-0 \
    openssl \
    poppler-utils \
    tesseract-ocr \
    tesseract-ocr-eng \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /tmp/processing \
    && chmod 755 /tmp/processing

COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:${PATH}"

# Must follow the venv copy: certifi is what httpx — and so huggingface_hub — verifies
# against, and it lives in the venv. install-extra-ca certifi resolves the bundle with
# `import certifi`, so it has to run here, against the interpreter that will serve
# traffic. Patching the builder's copy would leave verification failing at runtime
# while the build looked clean.
ENV SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt
ENV REQUESTS_CA_BUNDLE=/etc/ssl/certs/ca-certificates.crt
COPY certs/ /tmp/extra-ca/
COPY scripts/install-extra-ca.sh /usr/local/bin/install-extra-ca
RUN install-extra-ca system \
    && install-extra-ca certifi

# Model weights and tokenizer vocabularies live on the shared novus_model_cache
# volume, populated by the model-warmer service before this container starts.
#
# Everything the pipeline loads at runtime must be present there, because the
# fallbacks are quiet: a missing tiktoken vocabulary downgrades token counting to a
# character estimate, and chunks then get sized against a number that is not the
# embedder's. scripts/warm-models.py therefore verifies each artifact and exits
# non-zero on a miss, so the failure surfaces at warm time rather than as silently
# mis-sized chunks in production.
#
# The warmer names the models explicitly rather than taking the docling CLI's default
# set, which also pulls RapidOCR — an OCR engine this service does not use (OCR goes
# through the tesseract CLI) whose import needs libGL.so.1, so the default set cannot
# even be fetched in this image. Layout and TableFormer are what
# app/services/docling_pipeline.py actually enables; both TableFormer generations are
# taken because the converter picks between them, and a miss would mean a silent
# runtime download attempt per worker.
ENV DOCLING_ARTIFACTS_PATH=/models/docling \
    TIKTOKEN_CACHE_DIR=/models/tiktoken \
    HF_HOME=/models/hf \
    TORCH_HOME=/models/torch
RUN mkdir -p /models/docling /models/tiktoken /models/hf /models/torch \
    && chmod -R 755 /models

COPY services/shared/ /app/shared/

# The cache warmer runs from inside this image, as the model-warmer-docling compose
# service. Warming from the consuming image rather than a separate warmer image is
# what makes it work at all: the four model stacks in this platform cannot coexist in
# one environment (spaCy/thinc is built against the numpy 1.x ABI while the docling
# stack requires numpy 2.x, and docling-core caps transformers below the version
# sentence-transformers wants here). Running each warm step in the image that will
# later read the artifact also guarantees it is written by the same library versions.
COPY scripts/warm-models.py /app/warm-models.py

# Copy application code
COPY services/pdf-processing-service/app/ /app/app/

# Set environment variables
ENV PYTHONPATH="/app:$PYTHONPATH"
ENV PYTHONUNBUFFERED=1
ENV SERVICE_NAME=pdf-processing-service
ENV SERVICE_VERSION=2.0.0

# Create non-root user for security
RUN useradd --create-home --shell /bin/bash app \
    && chown -R app:app /app /tmp/processing /models
USER app

# Health check: the worker publishes readiness to the metrics endpoint, which is
# the only HTTP surface it has. Checking for a live process is not enough, since a
# worker that has lost its Kafka consumer still has a live process.
HEALTHCHECK --interval=30s --timeout=10s --start-period=180s --retries=3 \
    CMD python -m app.healthcheck || exit 1

# Run the worker
CMD ["python", "-m", "app.worker"]
