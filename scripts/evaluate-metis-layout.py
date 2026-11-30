#!/usr/bin/env python3
"""Compare object layouts using the same directed HNSW edges and scoring steps."""

import argparse
import json
import math
from array import array
from collections import Counter
from pathlib import Path


def positive_int(value):
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return number


def modulo_object(vertex, owners, points_per_object):
    owner = vertex % owners
    chunk = vertex // owners // points_per_object
    return chunk * owners + owner


def load_objects(path, vertices, owners):
    objects = array("Q")
    with path.open(encoding="utf-8") as source:
        for vertex, row in enumerate(source):
            external_id, owner, chunk = map(int, row.split("\t"))
            if external_id != vertex or not 0 <= owner < owners or chunk < 0:
                raise ValueError(f"{path}:{vertex + 1}: invalid ID or object assignment")
            objects.append(chunk * owners + owner)
    if len(objects) != vertices:
        raise ValueError(f"{path}: expected {vertices} rows, found {len(objects)}")
    return objects


def summarize_histogram(histogram):
    count = sum(histogram.values())
    if not count:
        return None
    p95_rank = math.ceil(0.95 * count)
    position = 0
    p95 = None
    for value, frequency in sorted(histogram.items()):
        position += frequency
        if position >= p95_rank:
            p95 = value
            break
    mean = sum(value * frequency for value, frequency in histogram.items()) / count
    return {"mean": mean, "p95": p95, "max": max(histogram)}


def summarize_load(loads):
    stats = summarize_histogram(Counter(loads))
    stats["max_over_mean"] = stats["max"] / stats["mean"] if stats["mean"] else 0.0
    return stats


class StepStats:
    def __init__(self):
        self.object_counts = Counter()
        self.candidates = 0
        self.singleton_batches = 0

    def record(self, groups, candidates):
        self.object_counts[len(groups)] += 1
        self.candidates += candidates
        self.singleton_batches += sum(count == 1 for count in groups.values())

    def summary(self):
        steps = sum(self.object_counts.values())
        batches = sum(objects * nsteps for objects, nsteps in self.object_counts.items())
        return {
            "steps": steps,
            "logical_distance_batches": batches,
            "objects_per_step": summarize_histogram(self.object_counts),
            "candidates_per_object_batch": self.candidates / batches if batches else None,
            "singleton_batch_fraction": self.singleton_batches / batches if batches else None,
        }


class LayoutStats:
    def __init__(self, objects):
        self.objects = objects
        self.points_per_object = Counter(objects)
        self.cross_object_edges = 0
        self.cross_owner_edges = 0
        self.steps = {name: StepStats() for name in ("all_layers", "layer_0", "upper_layers")}
        self.object_batches = Counter()
        self.object_candidates = Counter()
        self.query_objects = set()
        self.unique_objects_per_query = Counter()

    def finish_query(self):
        self.unique_objects_per_query[len(self.query_objects)] += 1
        self.query_objects.clear()

    def record_step(self, layer, ids):
        groups = Counter(self.objects[vertex] for vertex in ids)
        self.steps["all_layers"].record(groups, len(ids))
        self.steps["layer_0" if layer == 0 else "upper_layers"].record(groups, len(ids))
        self.object_batches.update(groups.keys())
        self.object_candidates.update(groups)
        self.query_objects.update(groups)

    def summary(self, owners, edges):
        per_owner = [
            {"owner": owner, "objects": 0, "points": 0, "batches": 0, "candidates": 0}
            for owner in range(owners)
        ]
        for object_id, points in self.points_per_object.items():
            load = per_owner[object_id % owners]
            load["objects"] += 1
            load["points"] += points
            load["batches"] += self.object_batches[object_id]
            load["candidates"] += self.object_candidates[object_id]
        return {
            "objects": len(self.points_per_object),
            "points_per_object": summarize_load(self.points_per_object.values()),
            "cross_object_edge_fraction": self.cross_object_edges / edges,
            "cross_owner_edge_fraction": self.cross_owner_edges / edges,
            "steps": {name: stats.summary() for name, stats in self.steps.items()},
            "unique_objects_per_query": summarize_histogram(self.unique_objects_per_query),
            "object_batch_load": summarize_load(
                self.object_batches[object_id] for object_id in self.points_per_object
            ),
            "object_candidate_load": summarize_load(
                self.object_candidates[object_id] for object_id in self.points_per_object
            ),
            "owner_batch_load": summarize_load(load["batches"] for load in per_owner),
            "owner_candidate_load": summarize_load(load["candidates"] for load in per_owner),
            "per_owner": per_owner,
        }


def evaluate_edges(path, layouts, vertices, owners):
    edge_count = 0
    with path.open(encoding="utf-8") as source:
        for edge_count, row in enumerate(source, 1):
            left, right = map(int, row.split("\t"))
            if not 0 <= left < vertices or not 0 <= right < vertices:
                raise ValueError(f"{path}:{edge_count}: edge endpoint is outside the graph")
            for layout in layouts.values():
                left_object, right_object = layout.objects[left], layout.objects[right]
                layout.cross_object_edges += left_object != right_object
                layout.cross_owner_edges += left_object % owners != right_object % owners
    if not edge_count:
        raise ValueError(f"{path}: no edges")
    return edge_count


def evaluate_traces(path, layouts, vertices):
    current_query = None
    query_count = 0
    with path.open(encoding="utf-8") as source:
        for row_num, row in enumerate(source, 1):
            query_text, layer_text, candidate_text = row.split("\t")
            query, layer = int(query_text), int(layer_text)
            candidates = [int(candidate) for candidate in candidate_text.split(",")]
            if (
                query < 0
                or layer < 0
                or len(set(candidates)) != len(candidates)
                or any(not 0 <= candidate < vertices for candidate in candidates)
            ):
                raise ValueError(f"{path}:{row_num}: invalid scoring step")
            if query != current_query:
                if current_query is not None:
                    if query < current_query:
                        raise ValueError(f"{path}:{row_num}: query IDs must be ordered")
                    for layout in layouts.values():
                        layout.finish_query()
                current_query = query
                query_count += 1
            for layout in layouts.values():
                layout.record_step(layer, candidates)
    if not query_count:
        raise ValueError(f"{path}: no scoring steps")
    for layout in layouts.values():
        layout.finish_query()
    return query_count


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--layout", type=Path, required=True)
    parser.add_argument("--edges", type=Path, required=True)
    parser.add_argument("--traces", type=Path, required=True)
    parser.add_argument("--vertices", type=positive_int, required=True)
    parser.add_argument("--owners", type=positive_int, required=True)
    parser.add_argument("--points-per-object", type=positive_int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        modulo = array(
            "Q",
            (
                modulo_object(vertex, args.owners, args.points_per_object)
                for vertex in range(args.vertices)
            ),
        )
        metis = LayoutStats(load_objects(args.layout, args.vertices, args.owners))
        for object_id, count in metis.points_per_object.items():
            if count > args.points_per_object:
                owner = object_id % args.owners
                chunk = object_id // args.owners
                raise ValueError(
                    f"{args.layout}: owner {owner} chunk {chunk} contains {count} points, "
                    f"limit {args.points_per_object}"
                )
        layouts = {"modulo": LayoutStats(modulo), "metis": metis}
        edges = evaluate_edges(args.edges, layouts, args.vertices, args.owners)
        queries = evaluate_traces(args.traces, layouts, args.vertices)
        result = {
            "vertices": args.vertices,
            "owners": args.owners,
            "points_per_object_limit": args.points_per_object,
            "directed_layer_0_edges": edges,
            "queries": queries,
            "inputs": {
                "edges": str(args.edges),
                "traces": str(args.traces),
                "layout": str(args.layout),
            },
            **{name: layout.summary(args.owners, edges) for name, layout in layouts.items()},
        }
        with args.output.open("x", encoding="utf-8") as output:
            json.dump(result, output, indent=2)
            output.write("\n")
    except (OSError, OverflowError, ValueError) as exc:
        parser.exit(1, f"{parser.prog}: {exc}\n")


if __name__ == "__main__":
    main()
