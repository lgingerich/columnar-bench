#!/usr/bin/env bash
set -euxo pipefail

# Canonical S3-backed AWS sweep runner.
#
# Usage:
#   bash experiments/run-all.sh [datasets_csv] [sweep_id]
#
# Everything lives durably in S3 (s3://<bucket>/):
#   sccache/bins/<arch>/<name>-<hash>          — prebuilt release binaries (2s pull vs 17m rebuild)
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
EXPERIMENTS_CSV="${EXPERIMENTS_CSV:-core-formats,parquet-string-encodings,pushdown-ablation,parquet-readers}"
BUCKET="${SPOTBENCH_S3_BUCKET:-${SCCACHE_BUCKET:-}}"
ARCH="$(uname -m)"
TARGET_DIR="${CARGO_TARGET_DIR:-./target}"

IFS=',' read -ra EXP_LIST <<< "$EXPERIMENTS_CSV"

# Derive needed formats and runner binaries directly from experiments/catalog.json + experiment.json
ALL_FORMATS=()
RUNNER_BINS=(df-fetch df-parquet)
while IFS='=' read -r kind val; do
  if [ "$kind" = "FORMAT" ]; then
    ALL_FORMATS+=("$val")
  elif [ "$kind" = "BIN" ]; then
    RUNNER_BINS+=("$val")
  fi
done < <(python3 - "$EXPERIMENTS_CSV" <<'PY'
import json, sys

catalog = json.load(open("experiments/catalog.json"))
cat_variants = catalog.get("variants", {})
formats = []
bins = ["df-fetch", "df-parquet"]

for exp_name in sys.argv[1].split(","):
    exp_name = exp_name.strip()
    if not exp_name:
        continue
    spec = json.load(open(f"experiments/{exp_name}/experiment.json"))
    variants = []
    for inc in spec.get("include", []):
        vid = inc if isinstance(inc, str) else inc["id"]
        variants.append(cat_variants[vid])
    variants.extend(spec.get("variants", []))
    for v in variants:
        fmt = v["format"]
        if fmt not in formats:
            formats.append(fmt)
        runner = v.get("runner")
        if runner:
            b = runner
        elif fmt.startswith("vortex"):
            b = "df-vortex"
        elif fmt == "lance":
            b = "df-lance"
        else:
            b = "df-parquet"
        if b not in bins:
            bins.append(b)

for f in formats:
    print(f"FORMAT={f}")
for b in bins:
    if b not in ("df-fetch", "df-parquet"):
        print(f"BIN={b}")
PY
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
      sha256sum runners/df-parquet/Cargo.toml runners/df-parquet/Cargo.lock runners/df-parquet/src/*.rs runners/bench-common/Cargo.toml runners/bench-common/src/*.rs | sha256sum | cut -c1-16
      ;;
    df-parkay)
      sha256sum runners/df-parkay/Cargo.toml runners/df-parkay/Cargo.lock runners/df-parkay/src/*.rs runners/bench-common/Cargo.toml runners/bench-common/src/*.rs | sha256sum | cut -c1-16
      ;;
    df-vortex)
      sha256sum runners/df-vortex/Cargo.toml runners/df-vortex/Cargo.lock runners/df-vortex/src/*.rs runners/bench-common/Cargo.toml runners/bench-common/src/*.rs | sha256sum | cut -c1-16
      ;;
    df-lance)
      sha256sum runners/df-lance/Cargo.toml runners/df-lance/Cargo.lock runners/df-lance/src/*.rs runners/bench-common/Cargo.toml runners/bench-common/src/*.rs | sha256sum | cut -c1-16
      ;;
    df-fetch)
      sha256sum runners/df-fetch/Cargo.toml runners/df-fetch/Cargo.lock runners/df-fetch/src/*.rs | sha256sum | cut -c1-16
      ;;
  esac
}

format_signature() {
  local fmt="$1"
  local frse_sha arrow_sha vortex_sha vortex_frse_sha
  frse_sha="$(grep -A2 '^name = "frse"' runners/df-parquet/Cargo.lock | grep 'source =' | head -n1 | sed 's/.*#//' | tr -d '"')"
  arrow_sha="$(grep -A2 '^name = "parquet"' runners/df-parquet/Cargo.lock | grep 'source =' | head -n1 | sed 's/.*#//' | tr -d '"')"
  vortex_sha="$(grep -A2 '^name = "vortex"' runners/df-vortex/Cargo.lock | grep 'source =' | head -n1 | sed 's/.*#//' | tr -d '"')"
  vortex_frse_sha="$(grep -A2 '^name = "frse"' runners/df-vortex/Cargo.lock | grep 'source =' | head -n1 | sed 's/.*#//' | tr -d '"')"
  case "$fmt" in
    parquet-zstd) echo "parquet-zstd:v1" ;;
    parquet-frse*) echo "parquet-frse:v2-dict-delta-alp:arrow=${arrow_sha}:frse=${frse_sha}" ;;
    parquet-fsst*|parquet-onpair*) echo "${fmt}:v2-delta-alp:arrow=${arrow_sha}" ;;
    vortex) echo "vortex:vortex=${vortex_sha}" ;;
    vortex-frse) echo "vortex-frse:vortex=${vortex_sha}:frse=${vortex_frse_sha}" ;;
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
    [ -f runners/df-vortex/Cargo.lock ] && s5cmd cp runners/df-vortex/Cargo.lock "${RUN_S3}/locks/df-vortex.Cargo.lock"
    [ -f runners/df-parkay/Cargo.lock ] && s5cmd cp runners/df-parkay/Cargo.lock "${RUN_S3}/locks/df-parkay.Cargo.lock"
  fi

  # Pull any prebuilt release binaries matching current source + lockfile hashes
  for name in columnar-bench "${RUNNER_BINS[@]}"; do
    h="$(bin_hash "$name")"
    remote_bin="s3://${BUCKET}/sccache/bins/${ARCH}/${name}-${h}"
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
  s5cmd ls "s3://${BUCKET}/sccache/bins/${ARCH}/columnar-bench-${h}" >/dev/null 2>&1 || \
    s5cmd cp "$BIN" "s3://${BUCKET}/sccache/bins/${ARCH}/columnar-bench-${h}"
fi

# Build and immediately upload each missing runner binary individually so a Spot
# reclamation mid-build never loses a completed runner binary.
for name in "${RUNNER_BINS[@]}"; do
  if [ ! -x "${TARGET_DIR}/release/${name}" ]; then
    echo "[build] building ${name} (release)"
    cargo build --release --manifest-path "runners/${name}/Cargo.toml"
  fi
  if [ -n "$BUCKET" ] && command -v s5cmd >/dev/null 2>&1 && [ -x "${TARGET_DIR}/release/${name}" ]; then
    h="$(bin_hash "$name")"
    s5cmd ls "s3://${BUCKET}/sccache/bins/${ARCH}/${name}-${h}" >/dev/null 2>&1 || \
      s5cmd cp "${TARGET_DIR}/release/${name}" "s3://${BUCKET}/sccache/bins/${ARCH}/${name}-${h}"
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
  for exp in "${EXP_LIST[@]}"; do
    "$BIN" prepare "$exp" --datasets "$ds"
  done

  # Cache any newly-built runner binaries and newly-prepared datasets in S3 immediately
  if [ -n "$BUCKET" ] && command -v s5cmd >/dev/null 2>&1; then
    for name in "${RUNNER_BINS[@]}"; do
      if [ -x "${TARGET_DIR}/release/${name}" ]; then
        h="$(bin_hash "$name")"
        s5cmd ls "s3://${BUCKET}/sccache/bins/${ARCH}/${name}-${h}" >/dev/null 2>&1 || \
          s5cmd cp "${TARGET_DIR}/release/${name}" "s3://${BUCKET}/sccache/bins/${ARCH}/${name}-${h}"
      fi
    done

    if ! s5cmd ls "s3://${BUCKET}/datasets/${tag}/raw/*" >/dev/null 2>&1; then
      s5cmd sync "data/${tag}/raw/*" "s3://${BUCKET}/datasets/${tag}/raw/" || \
        echo "[s3] warning: could not upload raw ${tag} to datasets/ (read-only runner role?); continuing"
    fi
    for fmt in "${ALL_FORMATS[@]}"; do
      if [ -f "data/${tag}/convert-${fmt}.json" ] && [ -d "data/${tag}/${fmt}" ]; then
        want_sig="$(format_signature "$fmt")"
        remote_meta="s3://${BUCKET}/datasets/${tag}/meta-${fmt}.txt"
        got_sig="$(s5cmd cat "$remote_meta" 2>/dev/null || true)"
        if [ "$got_sig" != "$want_sig" ]; then
          echo "[s3] uploading prepared ${tag}/${fmt} (${want_sig})"
          printf '%s\n' "$want_sig" > "data/${tag}/meta-${fmt}.txt"
          if s5cmd sync "data/${tag}/${fmt}/*" "s3://${BUCKET}/datasets/${tag}/${fmt}/" && \
             s5cmd cp "data/${tag}/convert-${fmt}.json" "s3://${BUCKET}/datasets/${tag}/convert-${fmt}.json" && \
             s5cmd cp "data/${tag}/meta-${fmt}.txt" "$remote_meta"; then
            :
          else
            echo "[s3] warning: could not upload prepared ${tag}/${fmt} to datasets/ (read-only runner role?); continuing"
          fi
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

  for exp in "${EXP_LIST[@]}"; do
    "$BIN" run "$exp" --datasets "$ds" "${RUN_EXTRA[@]}"
  done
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
for exp in "${EXP_LIST[@]}"; do
  "$BIN" report "$exp" --datasets "$DATASETS_CSV"
done

if [ -n "${RUN_S3:-}" ] && command -v s5cmd >/dev/null 2>&1; then
  s5cmd sync results/ "${RUN_S3}/results/"
fi
