#!/usr/bin/env bash
set -euxo pipefail

# Canonical S3-backed AWS sweep runner.
#
# Usage:
#   bash experiments/run-all.sh [datasets_csv] [sweep_id]
#
# Everything lives durably in S3 (s3://<bucket>/):
#   bins/<arch>/<name>-<hash>                  — prebuilt release binaries (2s pull vs 17m rebuild)
#   datasets/<tag>/raw/                        — raw source Parquet files
#   datasets/<tag>/<format>/                   — prepared format files (validated by lockfile SHA)
#   datasets/<tag>/convert-<format>.json       — conversion timing/size report
#   datasets/<tag>/meta-<format>.txt           — git SHA signature used to build this format
#   runs/<sweep_id>/experiments/               — experiment specs & runner scripts
#   runs/<sweep_id>/locks/                     — Cargo.lock snapshots
#   runs/<sweep_id>/convert/<tag>/             — conversion reports used in this run
#   runs/<sweep_id>/results/                   — per-variant JSONs (checkpointed live) + reports/CSVs/SVGs/HTML

DATASETS_CSV="${1:-tpch,blockchain,searchbench,clickbench,jsonbench}"
SWEEP_ID="${2:-${SPOTBENCH_SWEEP_ID:-aws-2026-12-16}}"
BUCKET="${SPOTBENCH_S3_BUCKET:-${SCCACHE_BUCKET:-}}"
ARCH="$(uname -m)"
TARGET_DIR="${CARGO_TARGET_DIR:-./target}"

ALL_FORMATS=(
  parquet-zstd
  parquet-frse
  parquet-frse-zstd
  parquet-frse-hybrid
  parquet-fsst-hybrid
  parquet-onpair-hybrid
  vortex
  vortex-frse
)

dataset_tag() {
  case "$1" in
    tpch|tpch-sf10) echo "tpch-sf10" ;;
    blockchain) echo "blockchain" ;;
    searchbench|searchbench-30m) echo "searchbench-30m" ;;
    clickbench) echo "clickbench" ;;
    jsonbench|jsonbench-10m) echo "jsonbench-10m" ;;
    *) echo "$1" ;;
  esac
}

bin_hash() {
  case "$1" in
    columnar-bench)
      sha256sum Cargo.toml Cargo.lock src/*.rs runners/bench-common/Cargo.toml runners/bench-common/src/*.rs | sha256sum | cut -c1-16
      ;;
    df-parquet)
      sha256sum runners/df-parquet/Cargo.toml runners/df-parquet/Cargo.lock runners/df-parquet/src/*.rs runners/bench-common/src/*.rs runners/datafusion-datasource-parquet-frse/src/*.rs | sha256sum | cut -c1-16
      ;;
    df-vortex)
      sha256sum runners/df-vortex/Cargo.toml runners/df-vortex/Cargo.lock runners/df-vortex/src/*.rs runners/bench-common/src/*.rs | sha256sum | cut -c1-16
      ;;
    df-fetch)
      sha256sum runners/df-fetch/Cargo.toml runners/df-fetch/Cargo.lock runners/df-fetch/src/*.rs | sha256sum | cut -c1-16
      ;;
  esac
}

format_signature() {
  local fmt="$1"
  local frse_sha arrow_sha vortex_sha
  frse_sha="$(grep -A2 '^name = "frse"' runners/df-parquet/Cargo.lock | grep 'source =' | head -n1 | sed 's/.*#//' | tr -d '"')"
  arrow_sha="$(grep -A2 '^name = "parquet"' runners/df-parquet/Cargo.lock | grep 'source =' | head -n1 | sed 's/.*#//' | tr -d '"')"
  vortex_sha="$(grep -A2 '^name = "vortex"' runners/df-vortex/Cargo.lock | grep 'source =' | head -n1 | sed 's/.*#//' | tr -d '"')"
  case "$fmt" in
    parquet-zstd) echo "parquet-zstd:v1" ;;
    parquet-frse*) echo "parquet-frse:arrow=${arrow_sha}:frse=${frse_sha}" ;;
    parquet-fsst*|parquet-onpair*) echo "${fmt}:arrow=${arrow_sha}" ;;
    vortex) echo "vortex:vortex=${vortex_sha}" ;;
    vortex-frse) echo "vortex-frse:vortex=${vortex_sha}:frse=${frse_sha}" ;;
    *) echo "${fmt}:v1" ;;
  esac
}

IFS=',' read -ra DS_LIST <<< "$DATASETS_CSV"

rm -rf results
mkdir -p results "${TARGET_DIR}/release"

if [ -n "$BUCKET" ] && command -v s5cmd >/dev/null 2>&1; then
  RUN_S3="s3://${BUCKET}/runs/${SWEEP_ID}"
  export SPOTBENCH_CHECKPOINT_URI="${RUN_S3}/results"
  export SPOTBENCH_PREBUILT_BINS=1
  echo "[s3] bucket=s3://${BUCKET} run=${RUN_S3}"

  # Save experiment specs & Cargo.lock provenance into the run prefix (skip in worker mode)
  if [ "${WORKER_MODE:-0}" != "1" ]; then
    s5cmd sync "experiments/*" "${RUN_S3}/experiments/"
    s5cmd cp runners/df-parquet/Cargo.lock "${RUN_S3}/locks/df-parquet.Cargo.lock"
    s5cmd cp runners/df-vortex/Cargo.lock "${RUN_S3}/locks/df-vortex.Cargo.lock"
  fi

  # Pull any prebuilt release binaries matching current source + lockfile hashes
  for name in columnar-bench df-parquet df-vortex df-fetch; do
    h="$(bin_hash "$name")"
    remote_bin="s3://${BUCKET}/bins/${ARCH}/${name}-${h}"
    if s5cmd ls "$remote_bin" >/dev/null 2>&1; then
      echo "[s3] pulling prebuilt ${name} (${h})"
      s5cmd cp "$remote_bin" "${TARGET_DIR}/release/${name}" && chmod +x "${TARGET_DIR}/release/${name}" || true
    fi
  done

  if [ "${BUILD_ONLY:-0}" != "1" ]; then
    # Resume any already-checkpointed results for this sweep
    if [ "${WORKER_MODE:-0}" = "1" ]; then
      for ds in "${DS_LIST[@]}"; do
        tag="$(dataset_tag "$ds")"
        mkdir -p "results/${tag}"
        s5cmd sync "${RUN_S3}/results/${tag}/*" "results/${tag}/" || true
      done
    else
      s5cmd sync "${RUN_S3}/results/*" results/ || true
    fi

    # Pull raw datasets and any up-to-date prepared format datasets from S3
    for ds in "${DS_LIST[@]}"; do
      tag="$(dataset_tag "$ds")"
      if [ ! -d "data/${tag}/raw" ] || [ -z "$(ls -A "data/${tag}/raw" 2>/dev/null || true)" ]; then
        mkdir -p "data/${tag}/raw"
        if s5cmd ls "s3://${BUCKET}/datasets/${tag}/raw/*" >/dev/null 2>&1; then
          s5cmd sync "s3://${BUCKET}/datasets/${tag}/raw/*" "data/${tag}/raw/"
        fi
      fi

      for fmt in "${ALL_FORMATS[@]}"; do
        want_sig="$(format_signature "$fmt")"
        remote_meta="s3://${BUCKET}/datasets/${tag}/meta-${fmt}.txt"
        remote_conv="s3://${BUCKET}/datasets/${tag}/convert-${fmt}.json"
        got_sig="$(s5cmd cat "$remote_meta" 2>/dev/null || true)"
        if [ "$got_sig" = "$want_sig" ] && s5cmd ls "$remote_conv" >/dev/null 2>&1; then
          echo "[s3] reusing prepared ${tag}/${fmt} (${want_sig})"
          mkdir -p "data/${tag}/${fmt}"
          s5cmd cp "$remote_conv" "data/${tag}/convert-${fmt}.json" || true
          s5cmd sync "s3://${BUCKET}/datasets/${tag}/${fmt}/*" "data/${tag}/${fmt}/" || true
        fi
      done
    done
  fi
fi

BIN="${TARGET_DIR}/release/columnar-bench"
if [ ! -x "$BIN" ]; then
  cargo build --release
fi
if [ -n "$BUCKET" ] && command -v s5cmd >/dev/null 2>&1; then
  h="$(bin_hash columnar-bench)"
  s5cmd ls "s3://${BUCKET}/bins/${ARCH}/columnar-bench-${h}" >/dev/null 2>&1 || \
    s5cmd cp "$BIN" "s3://${BUCKET}/bins/${ARCH}/columnar-bench-${h}"
fi

# Build and immediately upload each missing runner binary individually so a Spot
# reclamation mid-build never loses a completed runner binary.
for name in df-fetch df-parquet df-vortex; do
  if [ ! -x "${TARGET_DIR}/release/${name}" ]; then
    echo "[build] building ${name} (release)"
    cargo build --release --manifest-path "runners/${name}/Cargo.toml"
  fi
  if [ -n "$BUCKET" ] && command -v s5cmd >/dev/null 2>&1 && [ -x "${TARGET_DIR}/release/${name}" ]; then
    h="$(bin_hash "$name")"
    s5cmd ls "s3://${BUCKET}/bins/${ARCH}/${name}-${h}" >/dev/null 2>&1 || \
      s5cmd cp "${TARGET_DIR}/release/${name}" "s3://${BUCKET}/bins/${ARCH}/${name}-${h}"
  fi
done

if [ "${BUILD_ONLY:-0}" = "1" ]; then
  echo "[s3] BUILD_ONLY=1 complete — all release binaries built and synced to S3."
  exit 0
fi

# Process dataset-by-dataset so each dataset is prepared, uploaded to S3, and benchmarked
# before moving on — minimizing any work lost if Spot reclaims mid-sweep.
for ds in "${DS_LIST[@]}"; do
  tag="$(dataset_tag "$ds")"
  "$BIN" prepare core-formats --datasets "$ds"
  "$BIN" prepare parquet-string-encodings --datasets "$ds"

  # Cache any newly-built runner binaries and newly-prepared datasets in S3 immediately
  if [ -n "$BUCKET" ] && command -v s5cmd >/dev/null 2>&1; then
    for name in df-parquet df-vortex df-fetch; do
      if [ -x "${TARGET_DIR}/release/${name}" ]; then
        h="$(bin_hash "$name")"
        s5cmd ls "s3://${BUCKET}/bins/${ARCH}/${name}-${h}" >/dev/null 2>&1 || \
          s5cmd cp "${TARGET_DIR}/release/${name}" "s3://${BUCKET}/bins/${ARCH}/${name}-${h}"
      fi
    done

    if ! s5cmd ls "s3://${BUCKET}/datasets/${tag}/raw/*" >/dev/null 2>&1; then
      s5cmd sync "data/${tag}/raw/*" "s3://${BUCKET}/datasets/${tag}/raw/"
    fi
    for fmt in "${ALL_FORMATS[@]}"; do
      if [ -f "data/${tag}/convert-${fmt}.json" ] && [ -d "data/${tag}/${fmt}" ]; then
        want_sig="$(format_signature "$fmt")"
        remote_meta="s3://${BUCKET}/datasets/${tag}/meta-${fmt}.txt"
        got_sig="$(s5cmd cat "$remote_meta" 2>/dev/null || true)"
        if [ "$got_sig" != "$want_sig" ]; then
          echo "[s3] uploading prepared ${tag}/${fmt} (${want_sig})"
          s5cmd sync "data/${tag}/${fmt}/*" "s3://${BUCKET}/datasets/${tag}/${fmt}/"
          s5cmd cp "data/${tag}/convert-${fmt}.json" "s3://${BUCKET}/datasets/${tag}/convert-${fmt}.json"
          printf '%s\n' "$want_sig" > "data/${tag}/meta-${fmt}.txt"
          s5cmd cp "data/${tag}/meta-${fmt}.txt" "$remote_meta"
        fi
        s5cmd cp "data/${tag}/convert-${fmt}.json" "${RUN_S3}/convert/${tag}/convert-${fmt}.json"
      fi
    done
  fi

  if [ "${PREPARE_ONLY:-0}" = "1" ]; then
    continue
  fi

  RUN_EXTRA=()
  if [ "${WORKER_MODE:-0}" = "1" ]; then
    RUN_EXTRA+=(--no-report)
  fi

  "$BIN" run core-formats --datasets "$ds" "${RUN_EXTRA[@]}"
  "$BIN" run parquet-string-encodings --datasets "$ds" "${RUN_EXTRA[@]}"
  "$BIN" run pushdown-ablation --datasets "$ds" "${RUN_EXTRA[@]}"
done

if [ "${PREPARE_ONLY:-0}" = "1" ]; then
  echo "[s3] PREPARE_ONLY=1 complete — all binaries, raw datasets, and prepared formats synced to S3."
  exit 0
fi

if [ "${WORKER_MODE:-0}" = "1" ]; then
  echo "[worker] WORKER_MODE=1 complete — per-variant JSONs checkpointed to S3."
  exit 0
fi

# Generate unified cross-dataset reports across all requested datasets and sync to S3
"$BIN" report core-formats --datasets "$DATASETS_CSV"
"$BIN" report parquet-string-encodings --datasets "$DATASETS_CSV"
"$BIN" report pushdown-ablation --datasets "$DATASETS_CSV"

if [ -n "${RUN_S3:-}" ] && command -v s5cmd >/dev/null 2>&1; then
  s5cmd sync results/ "${RUN_S3}/results/"
fi
