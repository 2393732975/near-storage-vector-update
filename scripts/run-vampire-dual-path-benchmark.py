#!/usr/bin/env python3
"""Dual-path benchmark on Ceph Vampire: NSVU (Compute / OSD-CLS) vs Native RGW/LanceDB.

Runs both systems against the same physical SSD cluster and replication policy
(size=3, min_size=2), using identical base vectors, overwrite updates, queries,
and exact dynamic ground truth.

Supports:
- fbin (float32) and u8bin (uint8; native u8 in NSVU, float32 cast in RGW)
- l2 / ip (NSVU) and euclidean / cosine (RGW)
- Deferred single-shot full-coverage ANN indexing during RGW bulk ingest via
  live MON-to-RGW `rgw_s3vector_index_min_rows` control (restored before updates)
- Multiprocess RGW bulk ingestion with memmap streaming for large datasets
- Automatic RGW GC processing after cleanup
"""

from __future__ import annotations

import argparse
import concurrent.futures
import fcntl
import hashlib
import json
import os
import secrets
import shutil
import struct
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

import boto3
import numpy as np
from botocore.config import Config


# ---------------------------------------------------------------------------
# Multiprocess RGW worker globals
# ---------------------------------------------------------------------------
_MP_CLIENT = None
_MP_TARGET = None
_MP_BASE_MMAP = None
_MP_DTYPE = None
_MP_DIM = 0
_MP_KEY_OFFSET = 0


def _clear_proxy_env() -> None:
    for var in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
        os.environ.pop(var, None)
    os.environ["NO_PROXY"] = "*"


def _make_rgw_client_from_params(
    endpoint: str,
    ca_cert: str,
    creds_file: str,
    sdk_models_dir: str,
    read_timeout: int = 600,
    max_pool: int = 16,
):
    _clear_proxy_env()
    os.environ["AWS_DATA_PATH"] = sdk_models_dir
    key = json.loads(Path(creds_file).read_text())["keys"][0]
    return boto3.client(
        "s3vectors",
        endpoint_url=endpoint,
        verify=ca_cert,
        region_name="us-east-1",
        aws_access_key_id=key["access_key"],
        aws_secret_access_key=key["secret_key"],
        config=Config(
            connect_timeout=15,
            read_timeout=read_timeout,
            max_pool_connections=max_pool,
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )


def _mp_init_ingest_worker(
    endpoint: str,
    ca_cert: str,
    creds_file: str,
    sdk_models_dir: str,
    read_timeout: int,
    target: dict[str, str],
    vec_file: str,
    num_vecs: int,
    dim: int,
    dtype_str: str,
    key_offset: int,
) -> None:
    global _MP_CLIENT, _MP_TARGET, _MP_BASE_MMAP, _MP_DTYPE, _MP_DIM, _MP_KEY_OFFSET
    _MP_CLIENT = _make_rgw_client_from_params(endpoint, ca_cert, creds_file, sdk_models_dir, read_timeout, 8)
    _MP_TARGET = target
    _MP_DTYPE = np.uint8 if dtype_str == "u8" else np.float32
    _MP_DIM = dim
    _MP_KEY_OFFSET = key_offset
    _MP_BASE_MMAP = np.memmap(vec_file, dtype=_MP_DTYPE, mode="r", offset=8, shape=(num_vecs, dim))


def _mp_put_batch(span: tuple[int, int]) -> tuple[int, float]:
    s, e = span
    blk = _MP_BASE_MMAP[s:e]
    if _MP_DTYPE is np.uint8:
        blk = blk.astype(np.float32)
    recs = [{"key": f"row-{_MP_KEY_OFFSET + idx}", "data": {"float32": blk[idx - s].tolist()}} for idx in range(s, e)]
    t0 = time.monotonic()
    _MP_CLIENT.put_vectors(**_MP_TARGET, vectors=recs)
    return (e - s, (time.monotonic() - t0) * 1000.0)


# ---------------------------------------------------------------------------
# Utilities
# ---------------------------------------------------------------------------
def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(4 * 1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def run_cmd(cmd: list[str], *, timeout: int = 3600, capture: bool = True, env: dict[str, str] | None = None) -> str:
    res = subprocess.run(
        cmd,
        stdout=subprocess.PIPE if capture else None,
        stderr=subprocess.PIPE if capture else None,
        text=True,
        timeout=timeout,
        check=False,
        env=env,
    )
    if res.returncode != 0:
        msg = f"Command failed (rc={res.returncode}): {' '.join(cmd)}"
        if capture:
            msg += f"\nSTDOUT:\n{(res.stdout or '')[-2000:]}\nSTDERR:\n{(res.stderr or '')[-2000:]}"
        raise RuntimeError(msg)
    return (res.stdout or "").strip() if capture else ""


def ceph_cmd(*args: str, timeout: int = 60) -> str:
    return run_cmd(["sudo", "-n", "ceph", *args], timeout=timeout)


def ceph_json(*args: str, timeout: int = 60) -> Any:
    return json.loads(ceph_cmd(*args, "-f", "json", timeout=timeout))


def percentile_stats(values_ms: list[float]) -> dict[str, float]:
    if not values_ms:
        return {"count": 0, "avg_ms": 0.0, "p50_ms": 0.0, "p95_ms": 0.0, "p99_ms": 0.0, "max_ms": 0.0}
    arr = np.asarray(values_ms, dtype=np.float64)
    return {
        "count": int(arr.size),
        "avg_ms": round(float(arr.mean()), 3),
        "p50_ms": round(float(np.percentile(arr, 50)), 3),
        "p95_ms": round(float(np.percentile(arr, 95)), 3),
        "p99_ms": round(float(np.percentile(arr, 99)), 3),
        "max_ms": round(float(arr.max()), 3),
    }


def read_bin_header(path: Path) -> tuple[int, int]:
    with path.open("rb") as f:
        return struct.unpack("<II", f.read(8))


def read_bin_prefix(path: Path, count: int, vector_kind: str) -> np.ndarray:
    dtype = np.uint8 if vector_kind == "u8" else np.float32
    with path.open("rb") as f:
        n, d = struct.unpack("<II", f.read(8))
        if count > n:
            raise ValueError(f"{path} has only {n} vectors, requested {count}")
        data = np.fromfile(f, dtype=dtype, count=count * d)
    return data.reshape(count, d)


def write_bin(path: Path, arr: np.ndarray, vector_kind: str) -> None:
    dtype = np.uint8 if vector_kind == "u8" else np.float32
    arr = np.ascontiguousarray(arr, dtype=dtype)
    n, d = arr.shape
    with path.open("wb") as f:
        f.write(struct.pack("<II", n, d))
        arr.tofile(f)


def compute_exact_topk_streaming(
    base_file: Path,
    num_base: int,
    dim: int,
    vector_kind: str,
    overwrites: np.ndarray,
    queries: np.ndarray,
    metric: str,
    k: int = 10,
    block_size: int = 50_000,
) -> list[list[int]]:
    """Exact top-k over base[0:num_base] with labels [0:len(overwrites)] overwritten.
    metric in {'l2', 'ip', 'cosine'}. Uses blocked float32/float64 matmul (low RAM)."""
    dtype = np.uint8 if vector_kind == "u8" else np.float32
    base_mm = np.memmap(base_file, dtype=dtype, mode="r", offset=8, shape=(num_base, dim))
    q = queries.astype(np.float32, copy=True)
    if metric == "cosine":
        qn = np.linalg.norm(q, axis=1, keepdims=True)
        q = q / np.maximum(qn, 1e-12)
    q_norms = np.sum(q * q, axis=1, keepdims=True).astype(np.float64) if metric == "l2" else None

    q_count = q.shape[0]
    best_dists = np.full((q_count, k), np.inf, dtype=np.float64)
    best_ids = np.full((q_count, k), -1, dtype=np.int64)
    ow_n = overwrites.shape[0]

    for start in range(0, num_base, block_size):
        end = min(num_base, start + block_size)
        blk = np.array(base_mm[start:end], dtype=np.float32, copy=True)
        if start < ow_n:
            ov_end = min(end, ow_n)
            blk[: ov_end - start] = overwrites[start:ov_end].astype(np.float32)

        if metric == "l2":
            b_norms = np.sum(blk * blk, axis=1, keepdims=True).T.astype(np.float64)
            dists = q_norms + b_norms - 2.0 * (q @ blk.T).astype(np.float64)
            np.maximum(dists, 0.0, out=dists)
        elif metric == "ip":
            dists = 1.0 - (q @ blk.T).astype(np.float64)
        elif metric == "cosine":
            bn = np.linalg.norm(blk, axis=1, keepdims=True)
            blk /= np.maximum(bn, 1e-12)
            dists = 1.0 - (q @ blk.T).astype(np.float64)
        else:
            raise ValueError(f"Unsupported metric: {metric}")

        cand_k = min(k, end - start)
        part_idx = np.argpartition(dists, cand_k - 1, axis=1)[:, :cand_k]
        part_dists = np.take_along_axis(dists, part_idx, axis=1)
        part_ids = part_idx + start

        comb_dists = np.concatenate([best_dists, part_dists], axis=1)
        comb_ids = np.concatenate([best_ids, part_ids], axis=1)
        top_sel = np.argpartition(comb_dists, k - 1, axis=1)[:, :k]
        best_dists = np.take_along_axis(comb_dists, top_sel, axis=1)
        best_ids = np.take_along_axis(comb_ids, top_sel, axis=1)

    order = np.argsort(best_dists, axis=1)
    sorted_ids = np.take_along_axis(best_ids, order, axis=1)
    return sorted_ids.tolist()


def recall_at_k(got: list[list[int]], truth: list[list[int]], k: int = 10) -> float:
    assert len(got) == len(truth)
    hits = sum(len(set(g[:k]) & set(t[:k])) for g, t in zip(got, truth))
    return hits / (len(truth) * k)


def snapshot_rgw_pools() -> list[dict[str, Any]]:
    pools = ceph_json("osd", "pool", "ls", "detail")
    df_pools = {p["name"]: p["stats"] for p in ceph_json("df", "detail")["pools"]}
    out = []
    for p in pools:
        name = p["pool_name"]
        if "rgw" in name:
            st = df_pools.get(name, {})
            out.append({
                "pool": name,
                "size": p["size"],
                "min_size": p["min_size"],
                "pg_num": p["pg_num"],
                "crush_rule": p["crush_rule"],
                "objects": st.get("objects", 0),
                "stored_bytes": st.get("stored", 0),
                "bytes_used": st.get("bytes_used", 0),
            })
    return out


def snapshot_rgw_daemon_mem(service_name: str = "rgw.nsvuvector") -> dict[str, Any]:
    ds = ceph_json("orch", "ps", "--service-name", service_name, "--refresh")
    if not ds:
        return {}
    d = ds[0]
    return {
        "daemon_name": d.get("daemon_name"),
        "status_desc": d.get("status_desc"),
        "memory_usage_bytes": d.get("memory_usage"),
        "memory_usage_mib": round(d["memory_usage"] / (1024 * 1024), 1) if d.get("memory_usage") else None,
        "cpu_percentage": d.get("cpu_percentage"),
    }


def set_rgw_live_config(daemon_name: str, option: str, value: str | None, wait_s: int = 25) -> None:
    entity = f"client.{daemon_name}"
    if value is None:
        ceph_cmd("config", "rm", entity, option)
    else:
        ceph_cmd("config", "set", entity, option, value)
    deadline = time.monotonic() + wait_s
    while time.monotonic() < deadline:
        cfg = ceph_json("config", "show-with-defaults", entity)
        cur = next((x["value"] for x in cfg if x["name"] == option), None)
        if value is None:
            src = next((x["source"] for x in cfg if x["name"] == option), None)
            if src == "default":
                return
        elif str(cur) == str(value):
            return
        time.sleep(2.0)


def run_rgw_gc(image: str) -> None:
    run_cmd([
        "sudo", "-n", "docker", "run", "--rm", "--pull=never", "--network", "host",
        "-v", "/etc/ceph:/etc/ceph:ro", "--entrypoint", "/usr/bin/radosgw-admin",
        image, "gc", "process", "--include-all",
    ], timeout=600)


def run_docker_nsvu(
    image: str,
    cls_build_dir: Path,
    ceph_conf: Path,
    work_dir: Path,
    program: str,
    prog_args: list[str],
    extra_mounts: list[tuple[Path, str]] | None = None,
    timeout: int = 7200,
) -> str:
    cmd = [
        "sudo", "-n", "docker", "run", "--rm", "--pull=never", "--network", "host",
        "--user", f"{os.getuid()}:{os.getgid()}",
        "--mount", f"type=bind,src={cls_build_dir.resolve()},dst=/bin-nsvu,readonly",
        "--mount", f"type=bind,src={ceph_conf.resolve()},dst=/project-cluster.conf,readonly",
        "--mount", f"type=bind,src={work_dir.resolve()},dst=/trial",
    ]
    for src, dst in (extra_mounts or []):
        cmd.extend(["--mount", f"type=bind,src={src.resolve()},dst={dst},readonly"])
    cmd.extend(["--workdir", "/trial", "--entrypoint", f"/bin-nsvu/{program}", image, *prog_args])
    return run_cmd(cmd, timeout=timeout)


def prepare_inputs(args: argparse.Namespace, run_dir: Path) -> dict[str, Any]:
    inp_dir = run_dir / "inputs"
    inp_dir.mkdir(parents=True, exist_ok=True)

    n_hdr, dim = read_bin_header(args.base_fbin)
    elem_size = 1 if args.vector_kind == "u8" else 4
    n_file = (args.base_fbin.stat().st_size - 8) // (dim * elem_size)
    n_avail = min(n_hdr, n_file) if n_hdr > 0 else n_file
    assert args.num_base <= n_avail, f"base file has {n_avail} (hdr={n_hdr}, file={n_file}) < {args.num_base}"
    print(
        f"[prepare] scale={args.scale_name} base={args.num_base}/{n_avail} dim={dim} "
        f"kind={args.vector_kind} updates={args.num_updates} queries={args.num_queries}",
        flush=True,
    )

    updates = read_bin_prefix(args.update_fbin, args.num_updates, args.vector_kind)
    val_queries = read_bin_prefix(args.validation_fbin, args.num_queries, args.vector_kind)
    overwrite_probes = updates[:8].copy()

    # If using full base_fbin (matching actual file rows), avoid copying multi-GB files.
    if args.num_base == n_avail:
        base_source_path = args.base_fbin.resolve()
        base_sha = None  # recorded from path/size for huge files to save time
    else:
        base_arr = read_bin_prefix(args.base_fbin, args.num_base, args.vector_kind)
        base_source_path = inp_dir / f"base.{args.input_format}"
        write_bin(base_source_path, base_arr, args.vector_kind)
        del base_arr
        base_sha = sha256_file(base_source_path)

    updates_path = inp_dir / f"updates.{args.input_format}"
    queries_path = inp_dir / f"queries.{args.input_format}"
    probes_path = inp_dir / f"overwrite_probes.{args.input_format}"
    write_bin(updates_path, updates, args.vector_kind)
    write_bin(queries_path, val_queries, args.vector_kind)
    write_bin(probes_path, overwrite_probes, args.vector_kind)

    # Compute exact dynamic ground truth for NSVU metric and (if different) RGW metric
    t0 = time.monotonic()
    nsvu_val_truth = compute_exact_topk_streaming(
        base_source_path, args.num_base, dim, args.vector_kind, updates, val_queries, args.nsvu_metric, k=10
    )
    (inp_dir / f"validation_truth_{args.nsvu_metric}.json").write_text(json.dumps(nsvu_val_truth))

    rgw_gt_metric = "l2" if args.rgw_metric == "euclidean" else "cosine"
    if rgw_gt_metric == args.nsvu_metric:
        rgw_val_truth = nsvu_val_truth
    else:
        rgw_val_truth = compute_exact_topk_streaming(
            base_source_path, args.num_base, dim, args.vector_kind, updates, val_queries, rgw_gt_metric, k=10
        )
        (inp_dir / f"validation_truth_{rgw_gt_metric}.json").write_text(json.dumps(rgw_val_truth))
    gt_seconds = round(time.monotonic() - t0, 3)
    print(f"[prepare] Exact dynamic ground truth ({args.nsvu_metric}/{rgw_gt_metric}) computed in {gt_seconds}s", flush=True)

    # Frozen HNSW & METIS layout
    hnsw_mount_path: Path | None = None
    layout_mount_path: Path | None = None
    needs_nsvu = any(a.startswith("nsvu_") for a in args.arms)
    needs_metis = "nsvu_osd_metis_l1l2" in args.arms
    hnsw_build_seconds = 0.0
    metis_seconds = 0.0

    if needs_nsvu:
        if args.prebuilt_hnsw:
            hnsw_mount_path = args.prebuilt_hnsw.resolve()
            print(f"[prepare] Reusing prebuilt HNSW graph: {hnsw_mount_path}", flush=True)
        else:
            t_b = time.monotonic()
            hnsw_local = inp_dir / "base.hnsw"
            print(f"[prepare] Building frozen HNSW graph (N={args.num_base}, M={args.M}, efC={args.ef_construction})...", flush=True)
            run_docker_nsvu(
                args.vampire_image, args.cls_build_dir, args.ceph_conf, inp_dir,
                "nsvu-base-importer",
                [
                    "--input", f"/base_dir/{base_source_path.name}", "--input-format", args.input_format,
                    "--num-vectors", str(args.num_base), "--dim", str(dim),
                    "--vector-kind", args.vector_kind, "--metric", args.nsvu_metric,
                    "--M", str(args.M), "--ef", str(args.ef_construction),
                    "--threads", str(args.build_threads),
                    "--index-cache", "base.hnsw", "--index-cache-mode", "build",
                    "--build-only", "--metrics-out", "hnsw-build.json",
                ],
                extra_mounts=[(base_source_path.parent, "/base_dir")],
                timeout=7200,
            )
            hnsw_build_seconds = round(time.monotonic() - t_b, 3)
            hnsw_mount_path = hnsw_local
            print(f"[prepare] Built frozen HNSW graph in {hnsw_build_seconds}s", flush=True)

        if needs_metis:
            if args.prebuilt_layout:
                layout_mount_path = args.prebuilt_layout.resolve()
                print(f"[prepare] Reusing prebuilt METIS layout: {layout_mount_path}", flush=True)
            else:
                t_m = time.monotonic()
                print(f"[prepare] Extracting layer-0 edges and running METIS ({args.partitions} partitions)...", flush=True)
                run_docker_nsvu(
                    args.vampire_image, args.cls_build_dir, args.ceph_conf, inp_dir,
                    "metis-hnsw-input",
                    ["--index-cache", f"/hnsw_dir/{hnsw_mount_path.name}", "--edges", "edges.tsv"],
                    extra_mounts=[(hnsw_mount_path.parent, "/hnsw_dir")],
                    timeout=3600,
                )
                part_dir = inp_dir / "metis_partition"
                run_cmd([
                    sys.executable, str(Path(__file__).resolve().parent / "partition-metis-layout.py"),
                    "--edges", str(inp_dir / "edges.tsv"),
                    "--vertices", str(args.num_base),
                    "--owners", "4",
                    "--points-per-object", str(args.points_per_object),
                    "--partitions", str(args.partitions),
                    "--gpmetis", str(args.gpmetis),
                    "--index-bits", str(args.metis_index_bits),
                    "--output", str(part_dir),
                ], timeout=3600)
                layout_mount_path = (part_dir / "layout.tsv").resolve()
                metis_seconds = round(time.monotonic() - t_m, 3)
                print(f"[prepare] Generated METIS layout in {metis_seconds}s", flush=True)

    return {
        "dim": dim,
        "base_source_path": base_source_path,
        "updates_path": updates_path,
        "queries_path": queries_path,
        "probes_path": probes_path,
        "hnsw_mount_path": hnsw_mount_path,
        "layout_mount_path": layout_mount_path,
        "base_sha256": base_sha,
        "updates_sha256": sha256_file(updates_path),
        "queries_sha256": sha256_file(queries_path),
        "gt_seconds": gt_seconds,
        "hnsw_build_seconds": hnsw_build_seconds,
        "metis_seconds": metis_seconds,
        "nsvu_val_truth": nsvu_val_truth,
        "rgw_val_truth": rgw_val_truth,
    }


def run_nsvu_arm(args: argparse.Namespace, run_dir: Path, prep: dict[str, Any], arm: str) -> dict[str, Any]:
    print(f"\n[nsvu:{arm}] Starting arm...", flush=True)
    arm_dir = run_dir / arm
    arm_dir.mkdir(parents=True, exist_ok=True)
    inp_dir = run_dir / "inputs"

    tag = secrets.token_hex(4)
    prefix = f"nsvu_bench_{args.scale_name}_{tag}"
    meta_pool = f"{prefix}_meta"
    owner_prefix = f"{prefix}_owner_"
    pools = [meta_pool] + [f"{owner_prefix}{i}" for i in range(4)]
    client_name = f"client.{prefix}"

    created_pools: list[str] = []
    created_client = False
    try:
        auth_caps = []
        placements = []
        for pool in pools:
            ceph_cmd("osd", "pool", "create", pool, str(args.nsvu_pg_num), str(args.nsvu_pg_num),
                     "replicated", "replicated_rule", "--autoscale-mode=off")
            created_pools.append(pool)
            ceph_cmd("osd", "pool", "application", "enable", pool, "rados")
            cfg = ceph_json("osd", "pool", "get", pool, "all")
            assert (cfg["size"], cfg["min_size"]) == (3, 2), cfg
            omap = ceph_json("osd", "map", pool, "hnsw.global.meta")
            placements.append({
                "pool": pool,
                "size": cfg["size"],
                "min_size": cfg["min_size"],
                "pg_num": cfg["pg_num"],
                "crush_rule": cfg["crush_rule"],
                "pgid": omap["pgid"],
                "acting": omap["acting"],
                "primary": omap["acting_primary"],
            })
            auth_caps.append(f"allow * pool={pool}")

        keyring_path = arm_dir / "client.keyring"
        keyring_data = ceph_cmd("auth", "get-or-create", client_name, "mon", "allow r", "osd", ",".join(auth_caps))
        keyring_path.write_text(keyring_data + "\n")
        os.chmod(keyring_path, 0o600)
        created_client = True

        conn = [
            "--ceph-conf", "/project-cluster.conf",
            "--ceph-client", client_name,
            "--keyring", "client.keyring",
            "--expected-fsid", args.expected_fsid,
        ]
        pool_flags = [
            "--meta-pool", meta_pool,
            "--owner-pool-prefix", owner_prefix,
            "--owners", "4",
            "--points-per-object", str(args.points_per_object),
        ]
        common = [
            "--metric", args.nsvu_metric,
            "--M", str(args.M),
            "--input-format", args.input_format,
            "--dim", str(prep["dim"]),
            "--vector-kind", args.vector_kind,
        ]

        base_path: Path = prep["base_source_path"]
        hnsw_path: Path = prep["hnsw_mount_path"]
        extra_mounts: list[tuple[Path, str]] = [
            (inp_dir, "/inputs"),
            (base_path.parent, "/base_dir"),
            (hnsw_path.parent, "/hnsw_dir"),
        ]
        layout_flags: list[str] = []
        if arm == "nsvu_osd_metis_l1l2":
            layout_path: Path = prep["layout_mount_path"]
            extra_mounts.append((layout_path.parent, "/layout_dir"))
            layout_flags = ["--placement-layout", f"/layout_dir/{layout_path.name}"]

        # Auto-read dataset_sha256 from prebuilt base.hnsw.meta if present
        dataset_sha_flags: list[str] = []
        meta_sidecar = Path(str(hnsw_path) + ".meta")
        if meta_sidecar.exists():
            for line in meta_sidecar.read_text().splitlines():
                if line.startswith("dataset_sha256=") and line.split("=", 1)[1].strip():
                    dataset_sha_flags = ["--dataset-sha256", line.split("=", 1)[1].strip()]
                    break

        # 1. Import from frozen HNSW graph
        t_imp = time.monotonic()
        run_docker_nsvu(
            args.vampire_image, args.cls_build_dir, args.ceph_conf, arm_dir,
            "nsvu-base-importer",
            [
                *conn, *pool_flags, *common, *layout_flags, *dataset_sha_flags,
                "--input", f"/base_dir/{base_path.name}",
                "--num-vectors", str(args.num_base),
                "--ef", str(args.ef_construction),
                "--threads", "1",
                "--import-workers", str(args.import_workers),
                "--osd-op-timeout-seconds", str(args.osd_op_timeout_seconds),
                "--index-cache", f"/hnsw_dir/{hnsw_path.name}",
                "--index-cache-mode", "load",
                "--payload-batch-bytes", str(args.import_payload_batch_bytes),
                "--metrics-out", "import.json",
            ],
            extra_mounts=extra_mounts,
            timeout=28800,
        )
        import_wall_s = round(time.monotonic() - t_imp, 3)

        df_after_import = {p["name"]: p["stats"] for p in ceph_json("df", "detail")["pools"]}
        pool_usage_after_import = {
            p: {
                "objects": df_after_import.get(p, {}).get("objects", 0),
                "stored_bytes": df_after_import.get(p, {}).get("stored", 0),
                "bytes_used": df_after_import.get(p, {}).get("bytes_used", 0),
            }
            for p in pools
        }

        # 2. Initial checker
        init_chk = {"status": "skipped", "errors": 0, "warnings": 0}
        if not args.skip_initial_checker:
            run_docker_nsvu(
                args.vampire_image, args.cls_build_dir, args.ceph_conf, arm_dir,
                "nsvu-index-checker",
                [*conn, *pool_flags, *layout_flags, "--output", "initial-check.json"],
                extra_mounts=extra_mounts,
                timeout=3600,
            )
            init_chk = json.loads((arm_dir / "initial-check.json").read_text())
            assert init_chk["status"] == "pass" and init_chk["errors"] == 0 and init_chk["warnings"] == 0, init_chk

        # 3. Overwrite updates (4 workers)
        dist_mode = "compute" if arm == "nsvu_compute" else "osd"
        batch_flags: list[str] = []
        query_batch_flags: list[str] = []
        if arm == "nsvu_osd_metis_l1l2":
            batch_flags = [
                "--distance-object-batch",
                "--distance-microbatch",
                "--distance-microbatch-wait-us", "250",
                "--distance-microbatch-max-subrequests", "32",
                "--distance-executor-threads", "5",
            ]
            query_batch_flags = ["--distance-object-batch"]
        elif arm == "nsvu_osd_modulo":
            query_batch_flags = ["--distance-object-batch"]

        coord_base = [*conn, *pool_flags, *common, *layout_flags, "--recall-k", "10", "--distance-mode", dist_mode]

        t_upd = time.monotonic()
        run_docker_nsvu(
            args.vampire_image, args.cls_build_dir, args.ceph_conf, arm_dir,
            "nsvu-update-coordinator",
            [
                *coord_base,
                "--mode", "update",
                "--ef", str(args.ef_update),
                "--input", f"/base_dir/{base_path.name}",
                "--num-vectors", str(args.num_base),
                "--update-input", f"/inputs/{prep['updates_path'].name}",
                "--update-input-format", args.input_format,
                "--update-offset", "0",
                "--target-start", "0",
                "--num-updates", str(args.num_updates),
                "--update-parallelism", str(args.parallelism),
                "--fail-fast",
                *batch_flags,
                "--metrics-out", "update.json",
            ],
            extra_mounts=extra_mounts,
            timeout=21600,
        )
        update_wall_s = round(time.monotonic() - t_upd, 3)

        # 4. Final checker
        run_docker_nsvu(
            args.vampire_image, args.cls_build_dir, args.ceph_conf, arm_dir,
            "nsvu-index-checker",
            [*conn, *pool_flags, *layout_flags, "--output", "final-check.json"],
            extra_mounts=extra_mounts,
            timeout=10800,
        )
        fin_chk = json.loads((arm_dir / "final-check.json").read_text())
        assert fin_chk["status"] == "pass" and fin_chk["errors"] == 0 and fin_chk["warnings"] == 0, fin_chk

        # 5. Final validation queries
        t_q = time.monotonic()
        run_docker_nsvu(
            args.vampire_image, args.cls_build_dir, args.ceph_conf, arm_dir,
            "nsvu-update-coordinator",
            [
                *coord_base,
                "--mode", "query",
                "--ef", str(args.ef_query),
                "--input", f"/inputs/{prep['queries_path'].name}",
                "--num-vectors", str(args.num_queries),
                *query_batch_flags,
                "--query-results-out", "queries.jsonl",
                "--metrics-out", "query.json",
            ],
            extra_mounts=extra_mounts,
            timeout=7200,
        )
        query_wall_s = round(time.monotonic() - t_q, 3)

        # 6. 8 overwrite probe queries
        run_docker_nsvu(
            args.vampire_image, args.cls_build_dir, args.ceph_conf, arm_dir,
            "nsvu-update-coordinator",
            [
                *coord_base,
                "--mode", "query",
                "--ef", str(args.ef_query),
                "--input", f"/inputs/{prep['probes_path'].name}",
                "--num-vectors", "8",
                *query_batch_flags,
                "--query-results-out", "overwrite_probes.jsonl",
                "--metrics-out", "overwrite_probes_query.json",
            ],
            extra_mounts=extra_mounts,
            timeout=1800,
        )

        upd = json.loads((arm_dir / "update.json").read_text())
        qry = json.loads((arm_dir / "query.json").read_text())
        imp = json.loads((arm_dir / "import.json").read_text())
        obs = upd["observability"]

        assert upd["vectors_processed"] == args.num_updates
        assert upd["failed_updates"] == 0 and upd["rados_exec_retries"] == 0
        if arm == "nsvu_compute":
            assert upd["storage_access_mode"] == "raw_rados" and obs["total_cls_exec_calls"] == 0 and obs["total_raw_rados_calls"] > 0
        else:
            assert upd["storage_access_mode"] == "cls" and obs["total_cls_exec_calls"] > 0

        val_rows = [json.loads(line)["labels"] for line in (arm_dir / "queries.jsonl").read_text().splitlines()]
        probe_rows = [json.loads(line)["labels"] for line in (arm_dir / "overwrite_probes.jsonl").read_text().splitlines()]
        val_recall = recall_at_k(val_rows, prep["nsvu_val_truth"], k=10)
        overwrites_top1 = sum(1 for i, r in enumerate(probe_rows) if r and r[0] == i)

        q_lat = {
            "avg_ms": round(float(qry.get("avg_update_latency_ms", query_wall_s * 1000.0 / args.num_queries)), 3),
            "p50_ms": round(float(qry.get("p50_update_latency_ms", 0.0)), 3),
            "p95_ms": round(float(qry.get("p95_update_latency_ms", 0.0)), 3),
            "p99_ms": round(float(qry.get("p99_update_latency_ms", 0.0)), 3),
            "wall_seconds": query_wall_s,
        }
        sp = upd.get("stage_profile", {})

        summary = {
            "arm": arm,
            "storage_access_mode": upd["storage_access_mode"],
            "metric": args.nsvu_metric,
            "import_wall_seconds": import_wall_s,
            "import_metrics": imp,
            "pool_usage_after_import": pool_usage_after_import,
            "placements": placements,
            "updates_processed": upd["vectors_processed"],
            "failed_updates": upd["failed_updates"],
            "rados_exec_retries": upd["rados_exec_retries"],
            "update_wall_seconds": update_wall_s,
            "update_throughput_ops_s": round(upd["throughput_updates_per_sec"], 4),
            "update_latency_ms": {
                "avg_ms": round(upd["avg_update_latency_ms"], 3),
                "p50_ms": round(upd["p50_update_latency_ms"], 3),
                "p95_ms": round(upd["p95_update_latency_ms"], 3),
                "p99_ms": round(upd["p99_update_latency_ms"], 3),
            },
            "stage_ms_per_update": {
                "remote_distance_ms": round(float(sp.get("remote_distance_ms_per_update", 0.0)), 3),
                "graph_search_exclusive_ms": round(float(sp.get("full_graph_search_ms_per_update", 0.0)), 3),
                "patch_ms": round(float(sp.get("adjacency_patch_ms_per_update", 0.0)), 3),
                "global_meta_ms": round(float(sp.get("global_meta_update_ms_per_update", 0.0)), 3),
            },
            "rpc_observability": {
                "total_cls_exec_calls": obs["total_cls_exec_calls"],
                "total_raw_rados_calls": obs["total_raw_rados_calls"],
                "distance_batches": obs["distance_batches"],
                "candidates_per_distance_batch": obs["candidates_per_distance_batch"],
                "max_candidates_per_distance_batch": obs["max_candidates_per_distance_batch"],
                "avg_unique_distance_objects_per_update": obs["avg_unique_distance_objects_per_update_attempt"],
                "microbatch_rpcs": obs.get("distance_multi_query_rpcs", 0),
                "microbatch_subrequests": obs.get("distance_multi_query_subrequests", 0),
                "max_subrequests_per_rpc": obs.get("max_distance_subrequests_per_rpc", 0),
            },
            "initial_checker": {"status": init_chk["status"], "errors": init_chk["errors"], "warnings": init_chk["warnings"]},
            "final_checker": {"status": fin_chk["status"], "errors": fin_chk["errors"], "warnings": fin_chk["warnings"]},
            "validation_recall_at_10": round(val_recall, 6),
            "overwrites_top1": f"{overwrites_top1}/8",
            "query_latency": q_lat,
        }
        print(
            f"[nsvu:{arm}] DONE: imp={import_wall_s}s avg={summary['update_latency_ms']['avg_ms']}ms "
            f"p99={summary['update_latency_ms']['p99_ms']}ms thr={summary['update_throughput_ops_s']} ops/s "
            f"q_avg={q_lat['avg_ms']}ms recall@10={val_recall*100:.2f}% overwrites={overwrites_top1}/8",
            flush=True,
        )
        return summary
    finally:
        if created_client:
            try:
                ceph_cmd("auth", "del", client_name)
            except Exception as e:
                print(f"[nsvu:{arm}] WARN cleanup auth failed: {e}", file=sys.stderr)
        for pool in created_pools:
            try:
                ceph_cmd("osd", "pool", "rm", pool, pool, "--yes-i-really-really-mean-it")
            except Exception as e:
                print(f"[nsvu:{arm}] WARN cleanup pool {pool} failed: {e}", file=sys.stderr)
        if created_pools and args.num_base >= 10_000_000:
            # Wait for OSDs to reclaim deleted pool PGs/space before the next large arm starts
            reclaim_deadline = time.monotonic() + 300.0
            while time.monotonic() < reclaim_deadline:
                try:
                    df_now = ceph_json("df")
                    rem_pools = {p["name"] for p in df_now.get("pools", [])}
                    used_gib = df_now.get("stats", {}).get("total_used_raw_bytes", 0) / (1024**3)
                    if not (rem_pools & set(created_pools)) and used_gib < 40.0:
                        break
                except Exception:
                    pass
                time.sleep(5.0)
            time.sleep(10.0)


def run_rgw_arm(args: argparse.Namespace, run_dir: Path, prep: dict[str, Any]) -> dict[str, Any]:
    print("\n[rgw_lancedb] Starting native RGW/LanceDB arm...", flush=True)
    arm_dir = run_dir / "rgw_lancedb"
    arm_dir.mkdir(parents=True, exist_ok=True)

    updates = read_bin_prefix(prep["updates_path"], args.num_updates, args.vector_kind).astype(np.float32)
    val_queries = read_bin_prefix(prep["queries_path"], args.num_queries, args.vector_kind).astype(np.float32)
    probes = read_bin_prefix(prep["probes_path"], 8, args.vector_kind).astype(np.float32)

    client = _make_rgw_client_from_params(
        args.rgw_endpoint, str(args.rgw_ca_cert), str(args.rgw_credentials_file),
        str(args.sdk_models_dir), args.rgw_http_read_timeout, max(16, args.parallelism * 4),
    )
    bucket = f"nsvu-bench-{args.scale_name}-{secrets.token_hex(4)}"
    target = {"vectorBucketName": bucket, "indexName": "bench-idx"}

    pools_before = snapshot_rgw_pools()
    mem_before = snapshot_rgw_daemon_mem()
    created_bucket = False
    created_index = False
    deferred_set = False
    max_put_changed = False

    try:
        # Defer background ANN builds until all N base vectors are ingested
        if args.rgw_defer_index_until_full and args.rgw_daemon_name:
            print(f"[rgw_lancedb] Setting rgw_s3vector_index_min_rows={args.num_base} during bulk ingest...", flush=True)
            set_rgw_live_config(args.rgw_daemon_name, "rgw_s3vector_index_min_rows", str(args.num_base))
            deferred_set = True
        if args.rgw_put_batch_size > 500 and args.rgw_daemon_name:
            print(f"[rgw_lancedb] Setting rgw_s3vector_max_put_vectors={args.rgw_put_batch_size}...", flush=True)
            set_rgw_live_config(args.rgw_daemon_name, "rgw_s3vector_max_put_vectors", str(args.rgw_put_batch_size))
            max_put_changed = True

        client.create_vector_bucket(vectorBucketName=bucket)
        created_bucket = True
        client.create_index(
            **target,
            dataType="float32",
            dimension=prep["dim"],
            distanceMetric=args.rgw_metric,
        )
        created_index = True

        # 1. Multiprocess bulk ingest (streaming memmap, GIL-free JSON serialization).
        # Seed the first batch sequentially to avoid cold-start manifest creation races
        # across concurrent workers on a brand-new LanceDB index.
        t_ing = time.monotonic()
        batch_sz = args.rgw_put_batch_size
        batch_ranges = [(i, min(args.num_base, i + batch_sz)) for i in range(0, args.num_base, batch_sz)]
        batch_lat_ms: list[float] = []
        ingested = 0
        next_report = max(args.num_base // 10, batch_sz)

        if batch_ranges:
            s0, e0 = batch_ranges[0]
            base_dtype = np.uint8 if args.vector_kind == "u8" else np.float32
            mm0 = np.memmap(str(prep["base_source_path"]), dtype=base_dtype, mode="r", offset=8, shape=(args.num_base, prep["dim"]))
            blk0 = mm0[s0:e0]
            if base_dtype is np.uint8:
                blk0 = blk0.astype(np.float32)
            recs0 = [{"key": f"row-{idx}", "data": {"float32": blk0[idx - s0].tolist()}} for idx in range(s0, e0)]
            t_b0 = time.monotonic()
            client.put_vectors(**target, vectors=recs0)
            batch_lat_ms.append((time.monotonic() - t_b0) * 1000.0)
            ingested += (e0 - s0)
            del mm0

        remaining_ranges = batch_ranges[1:]
        if remaining_ranges:
            with concurrent.futures.ProcessPoolExecutor(
                max_workers=args.rgw_ingest_workers,
                initializer=_mp_init_ingest_worker,
                initargs=(
                    args.rgw_endpoint,
                    str(args.rgw_ca_cert),
                    str(args.rgw_credentials_file),
                    str(args.sdk_models_dir),
                    args.rgw_http_read_timeout,
                    target,
                    str(prep["base_source_path"]),
                    args.num_base,
                    prep["dim"],
                    args.vector_kind,
                    0,
                ),
            ) as pool:
                futs = [pool.submit(_mp_put_batch, span) for span in remaining_ranges]
                for fut in concurrent.futures.as_completed(futs):
                    cnt, lat = fut.result()
                    batch_lat_ms.append(lat)
                    ingested += cnt
                    if ingested >= next_report or ingested == args.num_base:
                        elapsed = time.monotonic() - t_ing
                        print(
                            f"[rgw_lancedb] Ingest progress: {ingested}/{args.num_base} "
                            f"({ingested*100.0/args.num_base:.1f}%) in {elapsed:.1f}s ({ingested/max(elapsed,1e-6):.1f} vec/s)",
                            flush=True,
                        )
                        while next_report <= ingested:
                            next_report += max(args.num_base // 10, batch_sz)

        ingest_wall_s = round(time.monotonic() - t_ing, 3)
        print(f"[rgw_lancedb] Ingested {args.num_base} vectors in {ingest_wall_s}s ({args.num_base/max(ingest_wall_s,1e-6):.1f} vec/s)", flush=True)

        # 2. Wait for single-shot 100%-coverage initial ANN build
        t_ann = time.monotonic()
        ann_history = []
        deadline = t_ann + args.rgw_ann_timeout_seconds
        final_initial_stats = None
        last_tuple = None
        stable_since = None
        while True:
            stats = client.get_index_stats(**target)["indexStats"]
            now = time.monotonic()
            ann_history.append({"seconds": round(now - t_ann, 3), **stats})
            (arm_dir / "initial_ann_history.json").write_text(json.dumps(ann_history, indent=2) + "\n")
            cur_tuple = (stats["numIndexSegments"], stats["numIndexedRows"], stats["numUnindexedRows"])
            if cur_tuple != last_tuple:
                last_tuple = cur_tuple
                stable_since = now
                print(f"[rgw_lancedb] ANN status @ {now - t_ann:.1f}s: {stats}", flush=True)
            if stats["numIndexSegments"] > 0 and stats["numIndexedRows"] >= args.num_base and stats["numUnindexedRows"] == 0:
                final_initial_stats = stats
                break
            if (
                stats["numIndexSegments"] > 0
                and stats["numIndexedRows"] > 0
                and (stats["numIndexedRows"] + stats["numUnindexedRows"]) >= args.num_base
                and (stats["numUnindexedRows"] / stats["numIndexedRows"]) < 0.10
                and (not args.rgw_defer_index_until_full or stats["numIndexedRows"] >= args.num_base)
                and stable_since is not None
                and (now - stable_since) >= 30.0
            ):
                final_initial_stats = stats
                break
            if now >= deadline:
                raise RuntimeError(f"Initial RGW ANN build timed out after {args.rgw_ann_timeout_seconds}s: {stats}")
            time.sleep(2.0)

        initial_ann_s = round(time.monotonic() - t_ann, 3)

        # Restore default min_rows=256 and max_put_vectors=500 before online update measurements
        if deferred_set and args.rgw_daemon_name:
            set_rgw_live_config(args.rgw_daemon_name, "rgw_s3vector_index_min_rows", None)
            deferred_set = False
        if max_put_changed and args.rgw_daemon_name:
            set_rgw_live_config(args.rgw_daemon_name, "rgw_s3vector_max_put_vectors", None)
            max_put_changed = False

        pools_after_base = snapshot_rgw_pools()
        mem_after_base = snapshot_rgw_daemon_mem()
        print(f"[rgw_lancedb] Initial ANN converged in {initial_ann_s}s: {final_initial_stats}, mem={mem_after_base.get('memory_usage_mib')} MiB", flush=True)

        # 3. Steady-state point read & query baseline latency
        point_read_ms: list[float] = []
        for idx in range(min(16, args.num_base)):
            tp = time.monotonic()
            out = client.get_vectors(**target, keys=[f"row-{idx}"], returnData=True)["vectors"]
            point_read_ms.append((time.monotonic() - tp) * 1000.0)
            assert len(out) == 1 and len(out[0]["data"]["float32"]) == prep["dim"]

        steady_q_ms: list[float] = []
        for idx in range(min(32, args.num_queries)):
            tq = time.monotonic()
            client.query_vectors(**target, queryVector={"float32": val_queries[idx].tolist()}, topK=10, returnDistance=True)
            steady_q_ms.append((time.monotonic() - tq) * 1000.0)

        # 4. Single-vector overwrite updates (args.parallelism concurrent workers)
        put_ack_ms: list[float] = []
        put_failures = 0
        lock = threading.Lock()
        next_idx = 0

        def worker_overwrite() -> None:
            nonlocal next_idx, put_failures
            c = _make_rgw_client_from_params(
                args.rgw_endpoint, str(args.rgw_ca_cert), str(args.rgw_credentials_file),
                str(args.sdk_models_dir), args.rgw_http_read_timeout, 4,
            )
            while True:
                with lock:
                    if next_idx >= args.num_updates:
                        return
                    i = next_idx
                    next_idx += 1
                vec = updates[i].tolist()
                t0 = time.monotonic()
                try:
                    c.put_vectors(**target, vectors=[{"key": f"row-{i}", "data": {"float32": vec}}])
                    dt = (time.monotonic() - t0) * 1000.0
                    with lock:
                        put_ack_ms.append(dt)
                        done_cnt = len(put_ack_ms)
                        if done_cnt % 20 == 0 or done_cnt == args.num_updates:
                            print(
                                f"[rgw_lancedb] Single overwrite progress: {done_cnt}/{args.num_updates} "
                                f"(avg={sum(put_ack_ms)/done_cnt:.1f}ms, last={dt:.1f}ms)",
                                flush=True,
                            )
                except Exception as exc:
                    with lock:
                        put_failures += 1
                    print(f"[rgw_lancedb] Overwrite {i} failed: {exc}", file=sys.stderr)

        t_ow = time.monotonic()
        with concurrent.futures.ThreadPoolExecutor(max_workers=args.parallelism) as pool:
            futs = [pool.submit(worker_overwrite) for _ in range(args.parallelism)]
            for f in futs:
                f.result()
        overwrite_wall_s = round(time.monotonic() - t_ow, 3)

        # Visibility probe on 8 single overwrites
        vis_ack_ms: list[float] = []
        vis_point_ms: list[float] = []
        vis_query_ms: list[float] = []
        for i in range(8):
            vec = updates[i].tolist()
            t0 = time.monotonic()
            client.put_vectors(**target, vectors=[{"key": f"row-{i}", "data": {"float32": vec}}])
            vis_ack_ms.append((time.monotonic() - t0) * 1000.0)
            while True:
                got = client.get_vectors(**target, keys=[f"row-{i}"], returnData=True)["vectors"]
                if got and np.allclose(got[0]["data"]["float32"], updates[i], atol=1e-5):
                    vis_point_ms.append((time.monotonic() - t0) * 1000.0)
                    break
            while True:
                qres = client.query_vectors(**target, queryVector={"float32": vec}, topK=1, returnDistance=True)["vectors"]
                if qres and qres[0]["key"] == f"row-{i}":
                    vis_query_ms.append((time.monotonic() - t0) * 1000.0)
                    break

        stats_after_single_ow = client.get_index_stats(**target)["indexStats"]

        # 5. Final validation queries + 8 overwrite probes
        val_rows: list[list[int]] = []
        val_q_ms: list[float] = []
        t_vq = time.monotonic()
        for idx in range(args.num_queries):
            tq = time.monotonic()
            reply = client.query_vectors(**target, queryVector={"float32": val_queries[idx].tolist()}, topK=10, returnDistance=True)
            val_q_ms.append((time.monotonic() - tq) * 1000.0)
            val_rows.append([int(r["key"].removeprefix("row-")) for r in reply["vectors"]])
        val_q_wall_s = round(time.monotonic() - t_vq, 3)

        overwrites_top1 = 0
        for i in range(8):
            reply = client.query_vectors(**target, queryVector={"float32": probes[i].tolist()}, topK=10, returnDistance=True)
            labels = [int(r["key"].removeprefix("row-")) for r in reply["vectors"]]
            if labels and labels[0] == i:
                overwrites_top1 += 1

        val_recall = recall_at_k(val_rows, prep["rgw_val_truth"], k=10)
        pools_after_all = snapshot_rgw_pools()
        mem_after_all = snapshot_rgw_daemon_mem()

        print(
            f"[rgw_lancedb] DONE: ingest={ingest_wall_s}s ann={initial_ann_s}s "
            f"ow_ack_avg={percentile_stats(put_ack_ms)['avg_ms']}ms p99={percentile_stats(put_ack_ms)['p99_ms']}ms "
            f"thr={args.num_updates/max(overwrite_wall_s,1e-6):.2f} ops/s "
            f"q_avg={percentile_stats(val_q_ms)['avg_ms']}ms recall@10={val_recall*100:.2f}% "
            f"stats={stats_after_single_ow}",
            flush=True,
        )

        return {
            "arm": "rgw_lancedb",
            "endpoint": args.rgw_endpoint,
            "metric": args.rgw_metric,
            "defer_index_until_full": args.rgw_defer_index_until_full,
            "bucket": bucket,
            "ingest": {
                "vectors": args.num_base,
                "batch_size": batch_sz,
                "workers": args.rgw_ingest_workers,
                "wall_seconds": ingest_wall_s,
                "throughput_vec_s": round(args.num_base / max(ingest_wall_s, 1e-6), 2),
                "batch_latency_ms": percentile_stats(batch_lat_ms),
            },
            "initial_ann": {
                "convergence_seconds": initial_ann_s,
                "final_stats": final_initial_stats,
            },
            "steady_point_read_ms": percentile_stats(point_read_ms),
            "steady_query_32_ms": percentile_stats(steady_q_ms),
            "single_overwrites": {
                "updates": args.num_updates,
                "parallelism": args.parallelism,
                "failures": put_failures,
                "wall_seconds": overwrite_wall_s,
                "throughput_ops_s": round(args.num_updates / max(overwrite_wall_s, 1e-6), 4),
                "put_ack_latency_ms": percentile_stats(put_ack_ms),
                "visibility_probe_8": {
                    "put_ack_ms": percentile_stats(vis_ack_ms),
                    "exact_point_read_visible_ms": percentile_stats(vis_point_ms),
                    "top1_query_visible_ms": percentile_stats(vis_query_ms),
                },
                "index_stats_after_single_overwrites": stats_after_single_ow,
            },
            "validation_query": {
                "queries": args.num_queries,
                "wall_seconds": val_q_wall_s,
                "latency_ms": percentile_stats(val_q_ms),
                "recall_at_10": round(val_recall, 6),
                "overwrites_top1": f"{overwrites_top1}/8",
            },
            "rgw_mem_before": mem_before,
            "rgw_mem_after_base": mem_after_base,
            "rgw_mem_after_all": mem_after_all,
            "rgw_pools_before": pools_before,
            "rgw_pools_after_base": pools_after_base,
            "rgw_pools_after_all": pools_after_all,
        }
    finally:
        if deferred_set and args.rgw_daemon_name:
            try:
                set_rgw_live_config(args.rgw_daemon_name, "rgw_s3vector_index_min_rows", None)
            except Exception as e:
                print(f"[rgw_lancedb] WARN restore min_rows failed: {e}", file=sys.stderr)
        if max_put_changed and args.rgw_daemon_name:
            try:
                set_rgw_live_config(args.rgw_daemon_name, "rgw_s3vector_max_put_vectors", None)
            except Exception as e:
                print(f"[rgw_lancedb] WARN restore max_put_vectors failed: {e}", file=sys.stderr)
        if created_index:
            try:
                client.delete_index(**target)
            except Exception as e:
                print(f"[rgw_lancedb] WARN delete_index failed: {e}", file=sys.stderr)
        if created_bucket:
            try:
                client.delete_vector_bucket(vectorBucketName=bucket)
            except Exception as e:
                print(f"[rgw_lancedb] WARN delete_vector_bucket failed: {e}", file=sys.stderr)
        if args.rgw_gc_after_cleanup:
            try:
                print("[rgw_lancedb] Running RGW GC to reclaim deleted bucket space...", flush=True)
                run_rgw_gc(args.vampire_image)
            except Exception as e:
                print(f"[rgw_lancedb] WARN RGW GC failed: {e}", file=sys.stderr)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Vampire dual-path NSVU vs RGW/LanceDB benchmark.")
    parser.add_argument("--scale-name", required=True)
    parser.add_argument("--base-fbin", type=Path, required=True)
    parser.add_argument("--update-fbin", type=Path, required=True)
    parser.add_argument("--validation-fbin", type=Path, required=True)
    parser.add_argument("--input-format", choices=("fbin", "u8bin"), default="fbin")
    parser.add_argument("--vector-kind", choices=("f32", "u8"), default="f32")
    parser.add_argument("--nsvu-metric", choices=("l2", "ip"), default="l2")
    parser.add_argument("--rgw-metric", choices=("euclidean", "cosine"), default="euclidean")
    parser.add_argument("--num-base", type=int, required=True)
    parser.add_argument("--num-updates", type=int, required=True)
    parser.add_argument("--num-queries", type=int, required=True)
    parser.add_argument("--points-per-object", type=int, required=True)
    parser.add_argument("--partitions", type=int, required=True)
    parser.add_argument("--M", type=int, default=16)
    parser.add_argument("--ef-construction", type=int, default=200)
    parser.add_argument("--ef-update", type=int, default=256)
    parser.add_argument("--ef-query", type=int, default=256)
    parser.add_argument("--parallelism", type=int, default=4)
    parser.add_argument("--build-threads", type=int, default=16)
    parser.add_argument("--nsvu-pg-num", type=int, default=1)
    parser.add_argument("--import-workers", type=int, default=1)
    parser.add_argument("--osd-op-timeout-seconds", type=int, default=45)
    parser.add_argument("--import-payload-batch-bytes", type=int, default=16 * 1024 * 1024)
    parser.add_argument("--skip-initial-checker", action="store_true")
    parser.add_argument("--arms", default="rgw_lancedb,nsvu_compute,nsvu_osd_modulo,nsvu_osd_metis_l1l2")
    parser.add_argument("--rgw-put-batch-size", type=int, default=500)
    parser.add_argument("--rgw-ingest-workers", type=int, default=8)
    parser.add_argument("--rgw-http-read-timeout", type=int, default=600)
    parser.add_argument("--rgw-ann-timeout-seconds", type=int, default=3600)
    parser.add_argument("--rgw-daemon-name", default="rgw.nsvuvector.n115.phjboo")
    parser.add_argument("--no-rgw-defer-index", dest="rgw_defer_index_until_full", action="store_false")
    parser.set_defaults(rgw_defer_index_until_full=True)
    parser.add_argument("--no-rgw-gc", dest="rgw_gc_after_cleanup", action="store_false")
    parser.set_defaults(rgw_gc_after_cleanup=True)
    parser.add_argument("--prebuilt-hnsw", type=Path)
    parser.add_argument("--prebuilt-layout", type=Path)
    parser.add_argument("--expected-fsid", required=True)
    parser.add_argument("--ceph-conf", type=Path, default=Path("/etc/ceph/ceph.conf"))
    parser.add_argument("--vampire-image", required=True)
    parser.add_argument("--cls-build-dir", type=Path, required=True)
    parser.add_argument("--gpmetis", type=Path, required=True)
    parser.add_argument("--metis-index-bits", type=int, choices=(32, 64), default=64)
    parser.add_argument("--rgw-endpoint", default="https://192.168.6.115:9443")
    parser.add_argument("--rgw-ca-cert", type=Path, required=True)
    parser.add_argument("--rgw-credentials-file", type=Path, required=True)
    parser.add_argument("--sdk-models-dir", type=Path, required=True)
    parser.add_argument("--lock-file", type=Path, default=Path("results/.high-recall-experiment.lock"))
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    args.arms = [a.strip() for a in args.arms.split(",") if a.strip()]
    args.output_dir = args.output_dir.resolve()

    os.umask(0o077)
    actual_fsid = ceph_cmd("fsid")
    if actual_fsid != args.expected_fsid:
        raise RuntimeError(f"FSID mismatch: got {actual_fsid}, expected {args.expected_fsid}")

    args.lock_file.parent.mkdir(parents=True, exist_ok=True)
    with args.lock_file.open("a+") as lock_fd:
        fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        lock_fd.seek(0)
        lock_fd.truncate()
        lock_fd.write(f"{os.getpid()}\n")
        lock_fd.flush()

        args.output_dir.mkdir(parents=True, exist_ok=True)
        git_commit = run_cmd(["git", "rev-parse", "HEAD"])
        cls_sha = sha256_file(args.cls_build_dir / "libcls_hnsw_global.so")
        versions = ceph_json("versions")
        cluster_before = ceph_json("status")

        prep = prepare_inputs(args, args.output_dir)

        arm_results: dict[str, Any] = {}
        for arm in args.arms:
            if arm.startswith("nsvu_"):
                arm_results[arm] = run_nsvu_arm(args, args.output_dir, prep, arm)
            elif arm == "rgw_lancedb":
                arm_results[arm] = run_rgw_arm(args, args.output_dir, prep)
            else:
                raise ValueError(f"Unknown arm: {arm}")
            # Incrementally persist summary after each arm so partial progress is never lost
            partial = {
                "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "scale_name": args.scale_name,
                "git_commit": git_commit,
                "cls_sha256": cls_sha,
                "vampire_image": args.vampire_image,
                "fsid": actual_fsid,
                "ceph_versions": versions,
                "parameters": {
                    "num_base": args.num_base,
                    "dim": prep["dim"],
                    "vector_kind": args.vector_kind,
                    "nsvu_metric": args.nsvu_metric,
                    "rgw_metric": args.rgw_metric,
                    "num_updates": args.num_updates,
                    "num_queries": args.num_queries,
                    "parallelism": args.parallelism,
                    "M": args.M,
                    "ef_construction": args.ef_construction,
                    "ef_update": args.ef_update,
                    "ef_query": args.ef_query,
                    "points_per_object": args.points_per_object,
                    "partitions": args.partitions,
                    "arms": args.arms,
                },
                "input_digests": {
                    "base_sha256": prep["base_sha256"],
                    "updates_sha256": prep["updates_sha256"],
                    "queries_sha256": prep["queries_sha256"],
                    "gt_seconds": prep["gt_seconds"],
                    "hnsw_build_seconds": prep["hnsw_build_seconds"],
                    "metis_seconds": prep["metis_seconds"],
                },
                "arms": arm_results,
                "cluster_before_pgs": cluster_before["pgmap"]["pgs_by_state"],
                "cluster_after_pgs": ceph_json("status")["pgmap"]["pgs_by_state"],
            }
            (args.output_dir / "summary.json").write_text(json.dumps(partial, indent=2) + "\n")

        print(f"\n[DONE] Summary written to {args.output_dir / 'summary.json'}", flush=True)


if __name__ == "__main__":
    main()
