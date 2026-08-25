#!/usr/bin/env python3
"""
Populate the shared model cache volume.

Why this exists
---------------
Model weights used to reach the services two different ways, both of them costly:

  * pdf-processing-service baked Docling's layout and TableFormer weights into the
    image at build time (~500MB), plus a tiktoken vocabulary. Baking was introduced
    to fix a real problem -- every cold start otherwise raced to download the same
    weights behind an fcntl lock -- but it put those bytes into every layer, every
    registry copy and every node that pulls the image.

  * embedding-service, query-service and upload-service pointed HF_HOME at
    /tmp/model_cache with no volume behind it, so the cross-encoder and embedding
    weights were re-downloaded from Hugging Face on *every container restart*.

This script gets both properties at once: the weights are fetched once into a named
volume that all four services mount read-write at /models, and the services start
only after it has finished (compose `depends_on: service_completed_successfully`).
Model loading stays a local file read, with no lock and no per-restart download.

Design notes
------------
Idempotent by construction: every step checks for its artifact first and skips the
download if present, so restarting the warmer is cheap and safe. Deleting the volume
is the way to force a refresh.

Failures are loud. The quiet-fallback behaviour is the thing worth guarding against
here -- a missing tiktoken vocabulary silently downgrades token counting to a
character estimate, which means chunks get sized against a number that is not the
embedder's, and nothing errors. So each artifact is verified after fetching and a
miss exits non-zero, which fails the warmer and therefore blocks the dependent
services from starting.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tarfile
import time
import urllib.request
from pathlib import Path

MODELS_ROOT = Path(os.getenv("MODELS_ROOT", "/models"))
DOCLING_DIR = Path(os.getenv("DOCLING_ARTIFACTS_PATH", str(MODELS_ROOT / "docling")))
TIKTOKEN_DIR = Path(os.getenv("TIKTOKEN_CACHE_DIR", str(MODELS_ROOT / "tiktoken")))
HF_DIR = Path(os.getenv("HF_HOME", str(MODELS_ROOT / "hf")))
SPACY_DIR = Path(os.getenv("SPACY_DATA", str(MODELS_ROOT / "spacy")))

# Named explicitly rather than taking `docling-tools models download`'s default set.
# The default set also pulls RapidOCR, an OCR engine the pipeline does not use -- OCR
# goes through the tesseract CLI -- and importing it needs libGL.so.1, which the
# headless image has no reason to carry.
DOCLING_MODELS = ("layout", "tableformer", "tableformerv2")

# Transient read timeouts and truncated responses on the larger weight files are common
# enough on proxied or slow links that a single failure should not fail the warmer.
# Already-fetched files are cached and partial ones resume, so a retry only fetches
# what is still missing.
DOWNLOAD_ATTEMPTS = int(os.getenv("MODEL_DOWNLOAD_ATTEMPTS", "4"))

TIKTOKEN_ENCODING = os.getenv("TIKTOKEN_ENCODING", "cl100k_base")
CROSS_ENCODER_MODEL = os.getenv(
    "CROSS_ENCODER_MODEL", "cross-encoder/ms-marco-MiniLM-L-6-v2"
)
EMBEDDING_MODEL = os.getenv("LOCAL_EMBEDDING_MODEL", "sentence-transformers/all-MiniLM-L6-v2")
SPACY_MODEL = os.getenv("SPACY_MODEL", "en_core_web_lg")

# Which artifacts to warm. The warmer image cannot import every service's
# dependencies, so each step is opt-in via env and skipped cleanly when its library
# is absent. Defaults cover everything the default compose stack needs.
WARM_DOCLING = os.getenv("WARM_DOCLING", "true").lower() == "true"
WARM_TIKTOKEN = os.getenv("WARM_TIKTOKEN", "true").lower() == "true"
WARM_CROSS_ENCODER = os.getenv("WARM_CROSS_ENCODER", "true").lower() == "true"
WARM_EMBEDDING = os.getenv("WARM_EMBEDDING", "true").lower() == "true"
WARM_SPACY = os.getenv("WARM_SPACY", "true").lower() == "true"

# HF_HUB_DISABLE_XET makes the hub use its plain per-file endpoints instead of the Xet
# content-addressed backend. Xet reassembles a file from parallel byte ranges, and a
# proxy that coalesces or reorders those ranges breaks the reconstruction with
# "Byte range not sequential". The classic path issues one sequential request per
# file, which survives inspection. Slower, and only used here.
os.environ.setdefault("HF_HUB_DISABLE_XET", "1")
# The hub's default per-read timeout is 10s. Disabling Xet means each weight file is
# one long sequential stream, and a slow or proxied link stalls past 10s on the large
# ones (docling's layout model.safetensors is several hundred MB) -- which surfaces as
# httpx.ReadTimeout partway through an otherwise healthy download.
os.environ.setdefault("HF_HUB_DOWNLOAD_TIMEOUT", "120")
os.environ["HF_HOME"] = str(HF_DIR)
os.environ["SENTENCE_TRANSFORMERS_HOME"] = str(HF_DIR)
os.environ["TIKTOKEN_CACHE_DIR"] = str(TIKTOKEN_DIR)

FAILURES: list[str] = []


def log(msg: str) -> None:
    print(f"[warm-models] {msg}", flush=True)


def fail(step: str, exc: BaseException) -> None:
    FAILURES.append(step)
    log(f"FAILED {step}: {type(exc).__name__}: {exc}")
    # These two are by far the most common causes in this environment, and both look
    # like unrelated network noise unless spelled out.
    if "CERTIFICATE_VERIFY_FAILED" in str(exc):
        log(
            "  This network re-signs TLS. The warmer image needs the proxy's root CA; "
            "see certs/README.md."
        )
    if "not sequential" in str(exc):
        log("  The proxy is interfering with ranged transfers; HF_HUB_DISABLE_XET=1 is already set.")


def with_retries(step: str, action, fatal: tuple[type[BaseException], ...] = ()) -> bool:
    """
    Run a download step, retrying transient network failures.

    Every warm step here is one large HTTP download, and this network drops them
    partway through often enough that the observed failure modes -- httpx.ReadTimeout,
    "peer closed connection without sending complete message body" -- are the norm
    rather than the exception. Both are recoverable: the hub caches completed files and
    resumes partial ones, so the same step run twice in a row succeeds. Without retries
    a single dropped connection fails the warmer and, because the services are gated on
    it, blocks the whole stack.

    `fatal` lists exception types that retrying cannot help (a missing binary, an
    uninstalled library); those fail immediately.

    Returns True if the step succeeded. Failures are already reported via fail().
    """
    for attempt in range(1, DOWNLOAD_ATTEMPTS + 1):
        try:
            action()
            return True
        except fatal as exc:
            fail(step, exc)
            return False
        except Exception as exc:  # noqa: BLE001 - any failure here must be reported
            if attempt == DOWNLOAD_ATTEMPTS:
                fail(step, exc)
                return False
            backoff = 5 * attempt
            log(
                f"{step} attempt {attempt}/{DOWNLOAD_ATTEMPTS} failed "
                f"({type(exc).__name__}: {exc}); retrying in {backoff}s -- completed "
                "files are cached and will not be re-fetched"
            )
            time.sleep(backoff)
    return False


def warm_docling() -> None:
    # Skip on a completion marker, not on "the directory has something in it".
    #
    # The directory-is-non-empty test was wrong in both directions. The shared volume
    # predates this script and already carried a docling/ tree from the old
    # DOCLING_CACHE_DIR layout, so a fresh deployment skipped the download and reported
    # success against a directory that had never been verified. A download interrupted
    # halfway would have been skipped on the next run for the same reason.
    #
    # The marker is written only after the download has been verified, and it records
    # which models it covers, so adding a model to DOCLING_MODELS correctly invalidates
    # it.
    marker = DOCLING_DIR / ".warm-complete"
    expected = "\n".join(DOCLING_MODELS)
    if marker.is_file() and marker.read_text().strip() == expected:
        log(f"docling models already warmed in {DOCLING_DIR}, skipping")
        return

    DOCLING_DIR.mkdir(parents=True, exist_ok=True)
    log(f"downloading docling models {DOCLING_MODELS} -> {DOCLING_DIR}")
    command = [
        "docling-tools", "models", "download",
        "--output-dir", str(DOCLING_DIR),
        *DOCLING_MODELS,
    ]
    # FileNotFoundError means docling-tools is absent from the image; retrying is futile.
    if not with_retries(
        "docling",
        lambda: subprocess.run(command, check=True),
        fatal=(FileNotFoundError,),
    ):
        return

    if not any(DOCLING_DIR.iterdir()):
        fail("docling", RuntimeError(f"{DOCLING_DIR} is still empty after download"))
        return

    marker.write_text(expected + "\n")
    log("docling models OK")


def warm_tiktoken() -> None:
    TIKTOKEN_DIR.mkdir(parents=True, exist_ok=True)
    try:
        import tiktoken
    except ImportError as exc:
        fail("tiktoken", exc)
        return

    log(f"warming tiktoken encoding {TIKTOKEN_ENCODING} -> {TIKTOKEN_DIR}")
    try:
        enc = tiktoken.get_encoding(TIKTOKEN_ENCODING)
        # Encode something so the vocabulary is actually materialised on disk rather
        # than merely resolved.
        enc.encode("warm the vocabulary cache")
    except Exception as exc:  # noqa: BLE001 - any failure here must be reported
        fail("tiktoken", exc)
        return

    if not any(TIKTOKEN_DIR.iterdir()):
        fail("tiktoken", RuntimeError(f"{TIKTOKEN_DIR} is still empty after warming"))
    else:
        log("tiktoken OK")


def _warm_sentence_transformer(step: str, model_name: str, cls_name: str) -> None:
    HF_DIR.mkdir(parents=True, exist_ok=True)
    try:
        import sentence_transformers
    except ImportError as exc:
        fail(step, exc)
        return

    log(f"downloading {step} model {model_name} -> {HF_DIR}")
    # Instantiating is the download: sentence-transformers resolves the snapshot into
    # HF_HOME. Loading it also proves the weights are usable, not just present.
    if not with_retries(step, lambda: getattr(sentence_transformers, cls_name)(model_name)):
        return
    log(f"{step} OK")


def warm_cross_encoder() -> None:
    _warm_sentence_transformer("cross-encoder", CROSS_ENCODER_MODEL, "CrossEncoder")


def warm_embedding() -> None:
    _warm_sentence_transformer("embedding", EMBEDDING_MODEL, "SentenceTransformer")


def warm_spacy() -> None:
    target = SPACY_DIR / SPACY_MODEL
    if target.is_dir() and any(target.iterdir()):
        log(f"spaCy model already present at {target}, skipping")
        return

    try:
        import spacy
    except ImportError as exc:
        fail("spacy", exc)
        return

    SPACY_DIR.mkdir(parents=True, exist_ok=True)
    version = os.getenv("SPACY_MODEL_VERSION", "3.7.1")
    log(f"downloading spaCy model {SPACY_MODEL}-{version} -> {target}")

    # `spacy download` installs a pip package, which is exactly what was removed from
    # the image. The release archive is fetched and unpacked into the volume instead,
    # so metadata_extractor.py can spacy.load() it by path.
    extract_root = SPACY_DIR / f"{SPACY_MODEL}-{version}"
    archive = SPACY_DIR / f"{SPACY_MODEL}-{version}.tar.gz"
    url = (
        "https://github.com/explosion/spacy-models/releases/download/"
        f"{SPACY_MODEL}-{version}/{SPACY_MODEL}-{version}.tar.gz"
    )

    # urlretrieve rewrites the file from scratch on each attempt, so a truncated
    # archive from a dropped connection is replaced rather than resumed.
    if not with_retries("spacy", lambda: urllib.request.urlretrieve(url, archive)):
        return

    try:
        # filter="data" rejects absolute paths, parent-directory traversal, and device
        # nodes. It is the default from Python 3.14 and avoids the DeprecationWarning
        # 3.12 emits for an unfiltered extractall.
        with tarfile.open(archive) as tar:
            tar.extractall(SPACY_DIR, filter="data")
        archive.unlink()

        # The archive unpacks to <name>-<version>/<name>/<name>-<version>/, and the
        # innermost directory is the loadable model. It is moved to $SPACY_DATA/<name>
        # so the load path stays stable when the model version changes.
        inner = next(extract_root.glob(f"{SPACY_MODEL}/{SPACY_MODEL}-*"), None)
        if inner is None:
            raise RuntimeError(
                f"unexpected archive layout: no {SPACY_MODEL}-* directory under "
                f"{extract_root / SPACY_MODEL}"
            )

        if target.exists():
            shutil.rmtree(target)
        inner.rename(target)
        shutil.rmtree(extract_root, ignore_errors=True)

        # Prove it loads, so an archive layout change surfaces here rather than as a
        # degraded extraction on the first upload.
        spacy.load(str(target))
    except Exception as exc:  # noqa: BLE001 - any failure here must be reported
        fail("spacy", exc)
        return
    log("spaCy OK")


def hand_over_ownership() -> None:
    """
    Give the whole cache to the service user.

    The warmer runs as root so it can create the tree on a fresh volume, but every
    consumer runs as the unprivileged `app` user. Hugging Face writes a lock file
    under $HF_HOME/.locks on *every* load, even a fully cached offline one, so a
    root-owned tree makes the services fail with PermissionError at first use.
    """
    uid = int(os.getenv("MODEL_CACHE_UID", "1000"))
    gid = int(os.getenv("MODEL_CACHE_GID", "1000"))
    try:
        for path in (MODELS_ROOT, *MODELS_ROOT.rglob("*")):
            os.chown(path, uid, gid)
    except PermissionError:
        # Not running as root (e.g. a local dry run); the tree is already owned by
        # whoever created it, so there is nothing to fix.
        log("not root, skipping ownership hand-over")
        return
    log(f"cache ownership set to {uid}:{gid}")


def main() -> int:
    MODELS_ROOT.mkdir(parents=True, exist_ok=True)
    log(f"model cache root: {MODELS_ROOT}")

    steps = (
        (WARM_DOCLING, warm_docling),
        (WARM_TIKTOKEN, warm_tiktoken),
        (WARM_CROSS_ENCODER, warm_cross_encoder),
        (WARM_EMBEDDING, warm_embedding),
        (WARM_SPACY, warm_spacy),
    )
    for enabled, step in steps:
        if enabled:
            step()
        else:
            log(f"{step.__name__} disabled by env, skipping")

    hand_over_ownership()

    if FAILURES:
        log(f"FAILED steps: {', '.join(FAILURES)}")
        log(
            "Dependent services are gated on this container succeeding, so they will "
            "not start. Fix the cause above, or set the matching WARM_* variable to "
            "false to skip a model the deployment genuinely does not use."
        )
        return 1

    log("all requested models warmed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
