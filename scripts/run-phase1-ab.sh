#!/usr/bin/env bash
set -euo pipefail

if [[ "${1:-}" != "--confirm-reset" ]]; then
  echo "Refusing to reset experiment pools. Re-run with --confirm-reset." >&2
  exit 2
fi

: "${CEPH_KEYRING:?Set CEPH_KEYRING to a local, untracked Ceph keyring.}"
: "${DATASET_ROOT:?Set DATASET_ROOT to the benchmark dataset directory.}"

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
run_root=${RUN_ROOT:-"$repo_root/results/phase1-ab-$(date -u +%Y%m%dT%H%M%SZ)"}
repetitions=${REPETITIONS:-3}
window_seconds=${WINDOW_SECONDS:-300}
fixed_num_updates=${FIXED_NUM_UPDATES:-}
hnsw_index_cache=${HNSW_INDEX_CACHE:-}
hnsw_index_cache_mode=${HNSW_INDEX_CACHE_MODE:-disabled}
parallelism=${UPDATE_PARALLELISM:-4}
frontier_window=${FRONTIER_WINDOW:-1}
frontier_adaptive=${FRONTIER_ADAPTIVE:-false}
frontier_slack_fraction=${FRONTIER_SLACK_FRACTION:-0.25}
frontier_candidate_budget=${FRONTIER_CANDIDATE_BUDGET:-0.20}
frontier_min_batch_savings_ratio=${FRONTIER_MIN_BATCH_SAVINGS_RATIO:-0.25}
distance_object_batch=${DISTANCE_OBJECT_BATCH:-false}
distance_microbatch=${DISTANCE_MICROBATCH:-false}
distance_microbatch_wait_us=${DISTANCE_MICROBATCH_WAIT_US:-100}
distance_microbatch_max_bytes=${DISTANCE_MICROBATCH_MAX_BYTES:-262144}
distance_microbatch_max_candidates=${DISTANCE_MICROBATCH_MAX_CANDIDATES:-256}
distance_microbatch_max_subrequests=${DISTANCE_MICROBATCH_MAX_SUBREQUESTS:-32}
distance_executor_threads=${DISTANCE_EXECUTOR_THREADS:-5}
distance_target_max_inflight=${DISTANCE_TARGET_MAX_INFLIGHT:-0}
checker_batch_size=${CHECKER_BATCH_SIZE:-8192}
semantic_samples=${SEMANTIC_SAMPLES:-256}
semantic_min_edge_win_rate=${SEMANTIC_MIN_EDGE_WIN_RATE:-0.60}
osd_op_timeout_seconds=${OSD_OP_TIMEOUT_SECONDS:-45}
osd_op_retry_limit=${OSD_OP_RETRY_LIMIT:-3}
recall_k=${RECALL_K:-10}
paired_recall_max_regression=${PAIRED_RECALL_MAX_REGRESSION:-0.005}
read -r -a datasets <<< "${DATASETS:-gist1m text2image10m deep100m sift100m}"
read -r -a requested_modes <<< "${MODES:-compute osd}"

importer="$repo_root/build/nsvu-base-importer"
coordinator="$repo_root/build/nsvu-update-coordinator"
checker="$repo_root/build/nsvu-index-checker"
ceph_cli=(ceph --keyring "$CEPH_KEYRING")

[[ -x "$importer" && -x "$coordinator" && -x "$checker" ]] || {
  echo "Build importer, coordinator and checker before running phase 1." >&2
  exit 2
}
[[ "$repetitions" =~ ^[1-9][0-9]*$ ]] || { echo "REPETITIONS must be positive." >&2; exit 2; }
[[ "$window_seconds" =~ ^[0-9]+$ ]] || { echo "WINDOW_SECONDS must be non-negative." >&2; exit 2; }
if [[ -n "$fixed_num_updates" ]]; then
  [[ "$fixed_num_updates" =~ ^[1-9][0-9]*$ ]] || {
    echo "FIXED_NUM_UPDATES must be a positive integer." >&2
    exit 2
  }
  [[ "$window_seconds" == 0 ]] || {
    echo "FIXED_NUM_UPDATES requires WINDOW_SECONDS=0." >&2
    exit 2
  }
else
  (( window_seconds > 0 )) || { echo "WINDOW_SECONDS must be positive." >&2; exit 2; }
fi
if [[ -n "$hnsw_index_cache" ]]; then
  [[ "$hnsw_index_cache_mode" == build || "$hnsw_index_cache_mode" == load ]] || {
    echo "HNSW_INDEX_CACHE_MODE must be build or load when HNSW_INDEX_CACHE is set." >&2
    exit 2
  }
else
  [[ "$hnsw_index_cache_mode" == disabled ]] || {
    echo "HNSW_INDEX_CACHE_MODE requires HNSW_INDEX_CACHE." >&2
    exit 2
  }
fi
[[ "$parallelism" =~ ^[1-9][0-9]*$ ]] || { echo "UPDATE_PARALLELISM must be positive." >&2; exit 2; }
[[ "$frontier_window" =~ ^[1-9][0-9]*$ ]] || { echo "FRONTIER_WINDOW must be positive." >&2; exit 2; }
[[ "$frontier_adaptive" == true || "$frontier_adaptive" == false ]] || {
  echo "FRONTIER_ADAPTIVE must be true or false." >&2
  exit 2
}
if [[ "$frontier_adaptive" == true && "$frontier_window" -lt 2 ]]; then
  echo "FRONTIER_ADAPTIVE=true requires FRONTIER_WINDOW >= 2." >&2
  exit 2
fi
[[ "$distance_object_batch" == true || "$distance_object_batch" == false ]] || {
  echo "DISTANCE_OBJECT_BATCH must be true or false" >&2
  exit 1
}
[[ "$distance_microbatch" == true || "$distance_microbatch" == false ]] || {
  echo "DISTANCE_MICROBATCH must be true or false." >&2
  exit 2
}
[[ "$distance_microbatch_wait_us" =~ ^[0-9]+$ ]] || {
  echo "DISTANCE_MICROBATCH_WAIT_US must be non-negative." >&2
  exit 2
}
[[ "$distance_microbatch_max_bytes" =~ ^[1-9][0-9]*$ ]] || {
  echo "DISTANCE_MICROBATCH_MAX_BYTES must be positive." >&2
  exit 2
}
[[ "$distance_microbatch_max_candidates" =~ ^[1-9][0-9]*$ ]] || {
  echo "DISTANCE_MICROBATCH_MAX_CANDIDATES must be positive." >&2
  exit 2
}
[[ "$distance_microbatch_max_subrequests" =~ ^[1-9][0-9]*$ ]] || {
  echo "DISTANCE_MICROBATCH_MAX_SUBREQUESTS must be positive." >&2
  exit 2
}
[[ "$distance_executor_threads" =~ ^[1-9][0-9]*$ ]] || {
  echo "DISTANCE_EXECUTOR_THREADS must be positive." >&2
  exit 2
}
[[ "$distance_target_max_inflight" =~ ^[0-9]+$ ]] || {
  echo "DISTANCE_TARGET_MAX_INFLIGHT must be non-negative." >&2
  exit 2
}
if (( distance_target_max_inflight > 0 )) && [[ "$distance_microbatch" != true ]]; then
  echo "DISTANCE_TARGET_MAX_INFLIGHT requires DISTANCE_MICROBATCH=true." >&2
  exit 2
fi
[[ "$checker_batch_size" =~ ^[1-9][0-9]*$ ]] || { echo "CHECKER_BATCH_SIZE must be positive." >&2; exit 2; }
[[ "$semantic_samples" =~ ^[1-9][0-9]*$ ]] || { echo "SEMANTIC_SAMPLES must be positive." >&2; exit 2; }
python3 - "$semantic_min_edge_win_rate" <<'PY'
import sys

value = float(sys.argv[1])
if not 0.0 < value <= 1.0:
    raise SystemExit("SEMANTIC_MIN_EDGE_WIN_RATE must be in (0, 1].")
PY
[[ "$osd_op_timeout_seconds" =~ ^[1-9][0-9]*$ ]] || { echo "OSD_OP_TIMEOUT_SECONDS must be positive." >&2; exit 2; }
[[ "$osd_op_retry_limit" =~ ^[0-9]+$ ]] || { echo "OSD_OP_RETRY_LIMIT must be non-negative." >&2; exit 2; }
[[ "$recall_k" =~ ^[1-9][0-9]*$ ]] || { echo "RECALL_K must be positive." >&2; exit 2; }
python3 - "$paired_recall_max_regression" <<'PY'
import sys

value = float(sys.argv[1])
if not 0.0 <= value <= 1.0:
    raise SystemExit("PAIRED_RECALL_MAX_REGRESSION must be in [0, 1].")
PY
python3 - "$frontier_slack_fraction" "$frontier_candidate_budget" \
  "$frontier_min_batch_savings_ratio" <<'PY'
import sys

for name, raw in zip(
    ("FRONTIER_SLACK_FRACTION", "FRONTIER_CANDIDATE_BUDGET",
     "FRONTIER_MIN_BATCH_SAVINGS_RATIO"),
    sys.argv[1:]):
    value = float(raw)
    if not 0.0 <= value <= 1.0:
        raise SystemExit(f"{name} must be in [0, 1].")
PY
(( ${#datasets[@]} > 0 )) || { echo "DATASETS must not be empty." >&2; exit 2; }
(( ${#requested_modes[@]} > 0 )) || { echo "MODES must not be empty." >&2; exit 2; }
has_compute=false
has_osd=false
for mode in "${requested_modes[@]}"; do
  case "$mode" in
    compute)
      [[ "$has_compute" == false ]] || { echo "MODES contains duplicate compute." >&2; exit 2; }
      has_compute=true
      ;;
    osd)
      [[ "$has_osd" == false ]] || { echo "MODES contains duplicate osd." >&2; exit 2; }
      has_osd=true
      ;;
    *) echo "Unsupported mode in MODES: $mode" >&2; exit 2 ;;
  esac
done
if [[ "$distance_microbatch" == true && "$has_compute" == true ]]; then
  echo "DISTANCE_MICROBATCH=true requires an OSD-only MODES list." >&2
  exit 2
fi

frontier_args=(
  --frontier-window "$frontier_window"
  --frontier-slack-fraction "$frontier_slack_fraction"
  --frontier-candidate-budget "$frontier_candidate_budget"
  --frontier-min-batch-savings-ratio "$frontier_min_batch_savings_ratio"
)
if [[ "$frontier_adaptive" == true ]]; then
  frontier_args+=(--frontier-adaptive)
fi

distance_microbatch_args=()
if [[ "$distance_microbatch" == true ]]; then
  distance_microbatch_args=(
    --distance-microbatch
    --distance-microbatch-wait-us "$distance_microbatch_wait_us"
    --distance-microbatch-max-bytes "$distance_microbatch_max_bytes"
    --distance-microbatch-max-candidates "$distance_microbatch_max_candidates"
    --distance-microbatch-max-subrequests "$distance_microbatch_max_subrequests"
    --distance-executor-threads "$distance_executor_threads"
  )
  if (( distance_target_max_inflight > 0 )); then
    distance_microbatch_args+=(
      --distance-target-max-inflight "$distance_target_max_inflight"
    )
  fi
fi

index_cache_args=()
if [[ -n "$hnsw_index_cache" ]]; then
  index_cache_args=(
    --index-cache "$hnsw_index_cache"
    --index-cache-mode "$hnsw_index_cache_mode"
  )
fi

wait_for_clean_cluster() {
  local deadline=$((SECONDS + 300)) osd_stat pg_stat
  while true; do
    osd_stat=$("${ceph_cli[@]}" osd stat 2>/dev/null || true)
    pg_stat=$("${ceph_cli[@]}" pg stat 2>/dev/null || true)
    if [[ "$osd_stat" == *"5 up"* && "$osd_stat" == *"5 in"* ]] &&
       ! grep -Eq ' (inactive|peering|down|undersized|degraded|remapped|backfill|recovering|stale)' \
         <<<"$pg_stat"; then
      return
    fi
    if (( SECONDS >= deadline )); then
      echo "Cluster did not return to 5 up/5 in and active+clean: $osd_stat; $pg_stat" >&2
      return 1
    fi
    sleep 5
  done
}

load_dataset_config() {
  local dataset=$1
  case "$dataset" in
    gist1m)
      input="$DATASET_ROOT/gist1m/base.1M.fbin"
      update="$DATASET_ROOT/gist1m/query.public.1K.fbin"
      ground_truth="$DATASET_ROOT/gist1m/gt.public.1K.top1000.ibin"
      format=fbin dim=960 kind=f32 metric=l2 count=1000000 updates=1000 threads=32 ppo=16000
      ;;
    text2image10m)
      input="$DATASET_ROOT/text2image10m/base.10M.fbin"
      update="$DATASET_ROOT/text2image10m/query.public.100K.fbin"
      ground_truth="$DATASET_ROOT/text2image10m/text2image-10M.gt.bin"
      format=fbin dim=200 kind=f32 metric=ip count=10000000 updates=10000 threads=48 ppo=60000
      ;;
    deep100m)
      input="$DATASET_ROOT/deep100m/base.100M.fbin"
      update="$DATASET_ROOT/deep100m/query.public.10K.fbin"
      ground_truth="$DATASET_ROOT/deep100m/deep-100M.gt.bin"
      format=fbin dim=96 kind=f32 metric=l2 count=100000000 updates=10000 threads=64 ppo=160000
      ;;
    sift100m)
      input="$DATASET_ROOT/sift100m/base.u8bin"
      update="$DATASET_ROOT/sift100m/queries.u8bin"
      ground_truth="$DATASET_ROOT/sift100m/gt_100.bin"
      format=u8bin dim=128 kind=u8 metric=l2 count=100000000 updates=10000 threads=64 ppo=250000
      ;;
    *) echo "Unknown dataset: $dataset" >&2; return 2 ;;
  esac
  if [[ -n "$fixed_num_updates" ]]; then
    (( fixed_num_updates <= updates )) || {
      echo "FIXED_NUM_UPDATES=$fixed_num_updates exceeds $dataset update count $updates." >&2
      return 2
    }
    updates=$fixed_num_updates
  fi
  for path in "$input" "$update" "$ground_truth"; do
    [[ -r "$path" ]] || { echo "Required dataset file is not readable: $path" >&2; return 2; }
  done
}

record_placement() {
  local output=$1 pool pool_id
  for pool in nsvu_meta nsvu_owner_0 nsvu_owner_1 nsvu_owner_2 nsvu_owner_3 nsvu_owner_4; do
    "${ceph_cli[@]}" osd pool get "$pool" size
    pool_id=$("${ceph_cli[@]}" osd pool ls detail --format json | python3 -c \
      'import json,sys; name=sys.argv[1]; print(next(p["pool_id"] for p in json.load(sys.stdin) if p["pool_name"] == name))' "$pool")
    "${ceph_cli[@]}" pg map "${pool_id}.0"
  done >"$output/placement.txt"
}

validate_run() {
  local mode=$1 update_json=$2 check_json=$3
  python3 - "$mode" "$distance_microbatch" "$update_json" "$check_json" \
    "$fixed_num_updates" "$distance_target_max_inflight" <<'PY'
import json
import sys

mode = sys.argv[1]
expect_microbatch = sys.argv[2] == "true"
update = json.load(open(sys.argv[3], encoding="utf-8"))
check = json.load(open(sys.argv[4], encoding="utf-8"))
fixed_num_updates = int(sys.argv[5]) if sys.argv[5] else None
target_max_inflight = int(sys.argv[6])
quality = update.get("quality", {})
observability = update.get("observability", {})
summary = {
    "distance_mode": update.get("distance_mode"),
    "storage_access_mode": update.get("storage_access_mode"),
    "vectors_processed": update["vectors_processed"],
    "failed_updates": update["failed_updates"],
    "throughput_updates_per_sec": update["throughput_updates_per_sec"],
    "avg_update_latency_ms": update["avg_update_latency_ms"],
    "p99_update_latency_ms": update["p99_update_latency_ms"],
    "precommit_static_recall_at_k": quality.get("precommit_static_recall_at_k"),
    "checker_status": check["status"],
    "checker_errors": check["errors"],
    "checker_warnings": check["warnings"],
    "semantic_edge_win_rate": check["semantic_locality"]["edge_win_rate"],
    "total_cls_exec_calls": observability.get("total_cls_exec_calls"),
    "total_raw_rados_calls": observability.get("total_raw_rados_calls"),
}
print(summary)
if update.get("distance_mode") != mode:
    raise SystemExit(f"distance mode mismatch: expected {mode!r}")
if mode == "compute":
    if update.get("storage_access_mode") != "raw_rados":
        raise SystemExit("compute baseline did not report raw_rados access")
    if observability.get("total_cls_exec_calls") != 0:
        raise SystemExit("compute baseline invoked CLS")
    if not observability.get("total_raw_rados_calls", 0):
        raise SystemExit("compute baseline made no raw RADOS calls")
elif mode == "osd":
    if update.get("storage_access_mode") != "cls":
        raise SystemExit("OSD mode did not report CLS access")
    if not observability.get("total_cls_exec_calls", 0):
        raise SystemExit("OSD mode made no CLS calls")
if update.get("distance_microbatch") != expect_microbatch:
    raise SystemExit("distance microbatch mode mismatch")
if expect_microbatch:
    if not observability.get("distance_multi_query_rpcs", 0):
        raise SystemExit("distance microbatch made no multi-query RPCs")
    if not observability.get("distance_multi_query_subrequests", 0):
        raise SystemExit("distance microbatch processed no logical subrequests")
    if not observability.get("distance_executor_queue_samples", 0):
        raise SystemExit("distance executor recorded no queue samples")
    if not observability.get("distance_executor_rpc_samples", 0):
        raise SystemExit("distance executor recorded no RPC samples")
if update.get("distance_target_max_inflight") != target_max_inflight:
    raise SystemExit("distance target inflight limit mismatch")
if target_max_inflight:
    observed = observability.get("max_distance_target_inflight", 0)
    if observed < 1 or observed > target_max_inflight:
        raise SystemExit(
            "distance target inflight limit was violated: "
            f"limit={target_max_inflight}, observed={observed}"
        )
if update["failed_updates"] != 0 or check["status"] != "pass":
    raise SystemExit(1)
if fixed_num_updates is not None:
    if update["vectors_processed"] != fixed_num_updates:
        raise SystemExit(
            "fixed-update run processed an unexpected count: "
            f"expected={fixed_num_updates}, actual={update['vectors_processed']}"
        )
    if update.get("stopped_by_time_limit"):
        raise SystemExit("fixed-update run unexpectedly stopped by a time limit")
if not quality.get("ground_truth_enabled"):
    raise SystemExit("ground truth was not enabled")
if quality.get("evaluated_updates") != update["vectors_processed"]:
    raise SystemExit("Recall evaluation count does not match successful updates")
if not check["semantic_locality"].get("enabled"):
    raise SystemExit("Semantic locality check was not enabled")
if check["semantic_locality"].get("edges_compared", 0) == 0:
    raise SystemExit("Semantic locality check made no comparisons")
PY
}

if [[ -e "$run_root" ]]; then
  [[ -d "$run_root" ]] || { echo "RUN_ROOT is not a directory: $run_root" >&2; exit 2; }
  unexpected=$(find "$run_root" -mindepth 1 -maxdepth 1 \
    ! -name runner.log ! -name runner.pid -print -quit)
  [[ -z "$unexpected" ]] || { echo "RUN_ROOT is not empty: $run_root" >&2; exit 2; }
else
  mkdir -p "$run_root"
fi

# Pin client binaries for the whole multi-hour run. Rebuilding the repository
# while this process is active must not silently mix executable versions.
mkdir "$run_root/bin"
cp "$importer" "$coordinator" "$checker" "$repo_root/build/libcls_hnsw_global.so" \
  "$run_root/bin/"
importer="$run_root/bin/nsvu-base-importer"
coordinator="$run_root/bin/nsvu-update-coordinator"
checker="$run_root/bin/nsvu-index-checker"
cls_binary="$run_root/bin/libcls_hnsw_global.so"
exec > >(tee -a "$run_root/suite.log") 2>&1

{
  echo "phase1_strict_ab"
  echo "started_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "git_commit=$(git -C "$repo_root" rev-parse HEAD)"
  echo "coordinator_sha256=$(sha256sum "$coordinator" | awk '{print $1}')"
  echo "importer_sha256=$(sha256sum "$importer" | awk '{print $1}')"
  echo "checker_sha256=$(sha256sum "$checker" | awk '{print $1}')"
  echo "cls_sha256=$(sha256sum "$cls_binary" | awk '{print $1}')"
  echo "ceph_version=$(ceph --version)"
  echo "ceph_fsid=$("${ceph_cli[@]}" fsid)"
  echo "repetitions=$repetitions"
  echo "window_seconds=$window_seconds"
  echo "fixed_num_updates=${fixed_num_updates:-disabled}"
  echo "execution_limit=$([[ -n "$fixed_num_updates" ]] && echo fixed_updates || echo time_window)"
  echo "hnsw_index_cache_mode=$hnsw_index_cache_mode"
  echo "update_parallelism=$parallelism"
  echo "frontier_window=$frontier_window"
  echo "frontier_adaptive=$frontier_adaptive"
  echo "frontier_slack_fraction=$frontier_slack_fraction"
  echo "frontier_candidate_budget=$frontier_candidate_budget"
  echo "frontier_min_batch_savings_ratio=$frontier_min_batch_savings_ratio"
  echo "distance_object_batch=$distance_object_batch"
  echo "distance_microbatch=$distance_microbatch"
  echo "distance_microbatch_wait_us=$distance_microbatch_wait_us"
  echo "distance_microbatch_max_bytes=$distance_microbatch_max_bytes"
  echo "distance_microbatch_max_candidates=$distance_microbatch_max_candidates"
  echo "distance_microbatch_max_subrequests=$distance_microbatch_max_subrequests"
  echo "distance_executor_threads=$distance_executor_threads"
  echo "distance_target_max_inflight=$distance_target_max_inflight"
  echo "checker_batch_size=$checker_batch_size"
  echo "semantic_samples=$semantic_samples"
  echo "semantic_min_edge_win_rate=$semantic_min_edge_win_rate"
  echo "osd_op_timeout_seconds=$osd_op_timeout_seconds"
  echo "osd_op_retry_limit=$osd_op_retry_limit"
  echo "recall_k=$recall_k"
  echo "paired_recall_max_regression=$paired_recall_max_regression"
  echo "cache_condition=fresh-pool-after-import (not a controlled cold-cache run)"
  echo "modes=${requested_modes[*]}"
  echo "datasets=${datasets[*]}"
  for dataset in "${datasets[@]}"; do
    load_dataset_config "$dataset"
    stat -c "dataset_file=%n size=%s mtime=%y" "$input" "$update" "$ground_truth"
  done
} >"$run_root/manifest.txt"

for repetition in $(seq 1 "$repetitions"); do
  modes=("${requested_modes[@]}")
  if (( ${#requested_modes[@]} == 2 && repetition % 2 == 0 )); then
    modes=("${requested_modes[1]}" "${requested_modes[0]}")
  fi
  echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] repetition $repetition/$repetitions order=${modes[*]}"
  for dataset in "${datasets[@]}"; do
    load_dataset_config "$dataset"
    for mode in "${modes[@]}"; do
      distance_object_args=()
      if [[ "$mode" == osd && "$distance_object_batch" == true ]]; then
        distance_object_args=(--distance-object-batch)
      fi
      output="$run_root/rep-$repetition/$mode/$dataset"
      mkdir -p "$output"
      echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] reset/import rep=$repetition mode=$mode dataset=$dataset"
      wait_for_clean_cluster
      CEPH_KEYRING="$CEPH_KEYRING" \
        "$repo_root/scripts/initialize-experiment-pools.sh" --confirm-reset
      wait_for_clean_cluster
      record_placement "$output"

      "$importer" --keyring "$CEPH_KEYRING" --input "$input" --input-format "$format" \
        --dim "$dim" --vector-kind "$kind" --metric "$metric" --num-vectors "$count" \
        --points-per-object "$ppo" --threads "$threads" --metrics-out "$output/import.json" \
        --progress-out "$output/import.progress.json" "${index_cache_args[@]}"

      echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] update rep=$repetition mode=$mode dataset=$dataset"
      "$coordinator" --mode update --keyring "$CEPH_KEYRING" --input "$input" \
        --input-format "$format" --update-input "$update" --update-input-format "$format" \
        --ground-truth "$ground_truth" --recall-k "$recall_k" \
        --dim "$dim" --vector-kind "$kind" --metric "$metric" --num-vectors "$count" \
        --num-updates "$updates" --update-offset 0 --target-start 0 \
        --points-per-object "$ppo" --distance-mode "$mode" --distance-split-probe \
        --distance-probe-interval-ms 1000 --time-limit-seconds "$window_seconds" \
        --update-parallelism "$parallelism" "${frontier_args[@]}" \
        "${distance_object_args[@]}" "${distance_microbatch_args[@]}" \
        --osd-op-timeout-seconds "$osd_op_timeout_seconds" \
        --osd-op-retry-limit "$osd_op_retry_limit" \
        --metrics-out "$output/update.json" --progress-out "$output/update.progress.json"

      echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] check rep=$repetition mode=$mode dataset=$dataset"
      "$checker" --keyring "$CEPH_KEYRING" --owners 5 --points-per-object "$ppo" \
        --batch-size "$checker_batch_size" --reference-input "$input" \
        --reference-input-format "$format" --reference-count "$count" \
        --semantic-samples "$semantic_samples" \
        --semantic-min-edge-win-rate "$semantic_min_edge_win_rate" \
        --output "$output/index-check.json"
      validate_run "$mode" "$output/update.json" "$output/index-check.json"
      wait_for_clean_cluster
    done
    if [[ "$has_compute" == true && "$has_osd" == true ]]; then
      paired_output="$run_root/rep-$repetition/paired-quality/$dataset.json"
      python3 "$repo_root/scripts/compare-paired-recall.py" \
        "$run_root/rep-$repetition/compute/$dataset/update.json" \
        "$run_root/rep-$repetition/osd/$dataset/update.json" \
        --max-regression "$paired_recall_max_regression" \
        --output "$paired_output"
    fi
  done
done

python3 "$repo_root/scripts/summarize-phase1-ab.py" "$run_root" \
  --output "$run_root/summary.md" --json-output "$run_root/summary.json"
echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] phase-1 strict A/B passed: $run_root"
