#!/usr/bin/env python3
"""Partition a frozen HNSW graph into capacity-bounded Ceph objects with METIS."""

import argparse
import hashlib
import json
import re
import shutil
import subprocess
from pathlib import Path

import numpy as np


def digest(path):
    result = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(4 * 1024 * 1024), b""):
            result.update(block)
    return result.hexdigest()


def write_metis_graph(edges_path, graph_path, vertices, index_bits):
    edges = np.loadtxt(edges_path, delimiter="\t", dtype=np.int64, ndmin=2)
    if edges.shape[1] != 2 or not edges.size or edges.min() < 0 or edges.max() >= vertices:
        raise ValueError("expected nonempty source/target TSV with IDs in [0, vertices)")
    edges = edges[edges[:, 0] != edges[:, 1]]
    if not len(edges):
        raise ValueError("graph has no non-self edges")
    directed = np.unique(edges[:, 0] * vertices + edges[:, 1])
    del edges
    source, target = divmod(directed, vertices)
    # A reciprocal pair gets weight 2. A one-way HNSW edge gets weight 1.
    canonical = np.minimum(source, target) * vertices + np.maximum(source, target)
    pairs, weights = np.unique(canonical, return_counts=True)
    del directed, source, target, canonical
    limit = (1 << (index_bits - 1)) - 1
    if 2 * len(pairs) > limit or 2 * int(weights.sum()) > limit:
        raise ValueError("METIS index/weight limit exceeded. Use a verified 64-bit gpmetis.")
    left, right = divmod(pairs, vertices)
    reverse = right * vertices + left
    del left, right
    order = np.argsort(np.concatenate((pairs, reverse)))
    ordered = np.concatenate((pairs, reverse))[order]
    neighbors = (ordered % vertices) + 1
    weights = np.concatenate((weights, weights))[order]
    degrees = np.bincount(ordered // vertices, minlength=vertices)
    del pairs, reverse, order, ordered
    with graph_path.open("w", buffering=1024 * 1024) as stream:
        stream.write(f"{vertices} {len(neighbors) // 2} 001\n")
        offset = 0
        for degree in degrees:
            end = offset + int(degree)
            stream.write(" ".join(f"{v} {w}" for v, w in
                                  zip(neighbors[offset:end], weights[offset:end])))
            stream.write("\n")
            offset = end
    return len(neighbors) // 2


def assign_objects(parts, count, owners, points_per_object):
    if parts.min() < 0 or parts.max() >= count:
        raise ValueError("METIS returned an out-of-range partition")
    sizes = np.bincount(parts, minlength=count)
    if (sizes == 0).any() or sizes.max() > points_per_object:
        raise ValueError(f"partition sizes {sizes.min()}–{sizes.max()} violate capacity; "
                         "tighten --imbalance or adjust --partitions")
    per_owner = count // owners
    loads = [0] * owners
    chunks = [0] * owners
    addresses = np.empty((count, 2), dtype=np.int64)
    for part in sorted(range(count), key=lambda index: (-int(sizes[index]), index)):
        owner = min((i for i in range(owners) if chunks[i] < per_owner),
                    key=lambda i: (loads[i], i))
        addresses[part] = owner, chunks[owner]
        loads[owner] += int(sizes[part])
        chunks[owner] += 1
    return addresses, sizes, loads


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--edges", type=Path, required=True, help="Directed 0-based source/target TSV")
    parser.add_argument("--vertices", type=int, required=True)
    parser.add_argument("--owners", type=int, required=True)
    parser.add_argument("--points-per-object", type=int, required=True)
    parser.add_argument("--partitions", type=int, help="Defaults to baseline object count")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--imbalance", type=int, default=20, help="METIS ufactor in per mille")
    parser.add_argument("--gpmetis", default="gpmetis")
    parser.add_argument("--index-bits", type=int, choices=(32, 64), default=32,
                        help="Index width of the specified gpmetis build")
    parser.add_argument("--output", type=Path, required=True, help="New output directory")
    args = parser.parse_args()
    if not 1 < args.vertices <= 3_037_000_499 or args.owners < 1 or args.points_per_object < 1:
        parser.error("invalid vertex, owner or per-object point count")
    min_parts = (args.vertices + args.owners * args.points_per_object - 1) // (
        args.owners * args.points_per_object) * args.owners
    count = min_parts if args.partitions is None else args.partitions
    if count < max(2, min_parts) or count > args.vertices or count % args.owners:
        parser.error("partitions must fit capacity, be at least two and divide evenly among owners")
    if not 0 <= args.seed < 1 << 31 or not 1 <= args.imbalance < 1000:
        parser.error("invalid METIS seed or imbalance")
    binary_path = shutil.which(args.gpmetis)
    if not binary_path:
        parser.error(f"gpmetis not found: {args.gpmetis}")
    if args.vertices >= 1 << (args.index_bits - 1):
        parser.error("vertex count exceeds METIS index width")
    binary = Path(binary_path).resolve()

    args.output.mkdir(parents=True)
    graph = args.output / "input.graph"
    edge_count = write_metis_graph(args.edges, graph, args.vertices, args.index_bits)
    options = ["-ptype=kway", "-objtype=cut", f"-seed={args.seed}", f"-ufactor={args.imbalance}"]
    log_path = args.output / "gpmetis.log"
    with log_path.open("w") as log:
        completed = subprocess.run([str(binary), *options, str(graph), str(count)],
                                   stdout=log, stderr=subprocess.STDOUT)
    if completed.returncode:
        raise RuntimeError(f"gpmetis exited with {completed.returncode}. See {log_path}")
    parts = np.loadtxt(f"{graph}.part.{count}", dtype=np.int64, ndmin=1)
    if parts.shape != (args.vertices,):
        raise ValueError("expected one METIS partition per global ID")
    addresses, sizes, loads = assign_objects(parts, count, args.owners, args.points_per_object)
    layout = args.output / "layout.tsv"
    with layout.open("w", buffering=1024 * 1024) as stream:
        for node_id, (owner, chunk) in enumerate(addresses[parts]):
            stream.write(f"{node_id}\t{owner}\t{chunk}\n")
    metis_version = re.search(r"METIS [0-9.]+\b", log_path.read_text())
    manifest = {
        "vertices": args.vertices,
        "undirected_edges": edge_count,
        "owners": args.owners,
        "points_per_object": args.points_per_object,
        "partitions": count,
        "partition_size_min": int(sizes.min()),
        "partition_size_max": int(sizes.max()),
        "owner_vertices": loads,
        "metis_version": metis_version.group() if metis_version else None,
        "metis_index_bits": args.index_bits,
        "metis_executable_sha256": digest(binary),
        "metis_options": options,
        "edges_sha256": digest(args.edges),
        "layout_sha256": digest(layout),
    }
    (args.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(layout)


if __name__ == "__main__":
    main()
