#!/usr/bin/env python3
"""Run a six-arm reimport experiment, optionally continuing a validated checkpoint."""

import argparse
import importlib.util
from pathlib import Path
import re
import shutil
import sys


REPO = Path(__file__).resolve().parents[1]
DEFAULT_RUNNER = REPO / "results/sift100m-cleanup-resume-tools-LP8ZcIOd/matrix.py"


def load_runner(path):
    spec = importlib.util.spec_from_file_location("six_arm_matrix_runner", path)
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    return runner


def checkpoint_matrix(runner, archived):
    cases = [(layout, arm) for layout in runner.RUN_LAYOUTS for arm, *_ in runner.ARMS]

    class CheckpointMatrix(runner.Matrix):
        phase = None
        case_directory = None
        recycle_receipt = None

        def __init__(self, args, output):
            if args.index_reuse == "snapshot":
                raise RuntimeError("Checkpoint continuation requires the reimport protocol")
            args.index_reuse = "reimport"
            super().__init__(args, output)

        def status(self, state, **extra):
            if state == "stopped":
                extra["failed_stage"] = self.phase
            elif state != self.phase:
                self.stage_started_utc = runner.utc()
            self.phase = state
            super().status(
                state,
                stage_started_utc=getattr(self, "stage_started_utc", None),
                case_directory=str(self.case_directory) if self.case_directory else None,
                recycle_receipt=str(self.recycle_receipt) if self.recycle_receipt else None,
                **extra,
            )

        def wait_clean(self, guard, *, timeout=1800, allow_snaptrim=False):
            return super().wait_clean(guard, timeout=timeout, allow_snaptrim=allow_snaptrim)

        def load_checkpoint(self):
            status = runner.read(archived / "status.json")
            manifest = runner.read(archived / "manifest.json")
            prefix = manifest.get("experiment_prefix", "")
            if (
                status.get("state") != "stopped"
                or status.get("dataset") != self.args.dataset
                or manifest.get("dataset") != self.args.dataset
                or manifest.get("fsid") != runner.FSID
                or manifest.get("storage_protocol") != "reimport"
                or manifest.get("graph", {}).get("cache_sha256") != self.graph["cache_sha256"]
                or manifest.get("osds") != list(runner.OSDS)
                or manifest.get("update_case_order") != [list(case) for case in cases]
                or manifest.get("updates") != self.update["count"]
                or manifest.get("queries") != self.query["count"]
                or not re.fullmatch(r"nsvumatrix_[a-z0-9]+_[a-f0-9]{8}", prefix)
            ):
                raise RuntimeError("Archived checkpoint differs from the requested experiment")
            self.prefix = prefix
            summary_path = archived / "summary.json"
            if not summary_path.is_file():
                if status.get("completed"):
                    raise RuntimeError("Experiment checkpoint is missing its results")
                return manifest

            summary = runner.read(summary_path)
            expected_results = summary["arms"]
            if (
                summary.get("dataset") != self.args.dataset
                or summary.get("completed") != len(expected_results)
                or summary.get("total") != len(cases)
                or not 1 <= len(expected_results) <= len(cases)
                or [(row["layout"], row["aggregation"]) for row in expected_results]
                != cases[:len(expected_results)]
            ):
                raise RuntimeError("Accepted cases are not a prefix of the six-arm experiment")

            reference = runner.read(archived / "active-snapshot.json")
            truth = archived / "active.gt.ibin"
            if (
                reference["ground_truth_sha256"] != runner.sha(truth)
                or reference["base_sha256"] != self.base["sha256"]
                or reference["query_vectors_sha256"] != self.query["vectors_sha256"]
                or reference["queries"] != self.query["count"]
                or reference["active_replacement_count"] != self.update["count"]
            ):
                raise RuntimeError("Archived ground truth differs from the frozen input")

            flags = {arm: (l1, l2) for arm, l1, l2 in runner.ARMS}
            layout_identities = {}
            for expected in expected_results:
                layout, arm = expected["layout"], expected["aggregation"]
                directory = (archived / layout / arm).resolve()
                if directory.parent.parent.parent != runner.RESULTS or directory.parts[-2:] != (layout, arm):
                    raise RuntimeError(f"Unexpected source directory for {layout}/{arm}")
                update = runner.read(directory / "update.json")
                query = runner.read(directory / "query.json")
                score = runner.read(directory / "final-score.json")
                checker = runner.read(directory / "checker.json")
                imported = runner.read(directory / "import.json")
                identity = imported.get("placement_layout_identity")
                if layout == "modulo":
                    runner.require_layout(imported, None)
                elif not re.fullmatch(r"fnv1a64:[0-9a-f]+", identity or ""):
                    raise RuntimeError("Missing archived METIS layout identity")
                if identity != layout_identities.setdefault(layout, identity):
                    raise RuntimeError(f"Multiple layout identities for {layout}")
                for metrics in (update, query, checker):
                    runner.require_layout(metrics, identity)
                l1, l2 = flags[arm]
                runner.verify_route(update, "update", self.update["count"], self.params, l1, l2)
                runner.verify_route(query, "query", self.query["count"], self.params, l1, False)
                runner.clean_trace(directory / "updates.jsonl", self.update["count"])
                if (
                    score["ground_truth_sha256"] != reference["ground_truth_sha256"]
                    or score["recall_at_k"] < .90
                    or checker["status"] != "pass" or checker["errors"] or checker["warnings"]
                ):
                    raise RuntimeError(f"Archived {layout}/{arm} did not pass quality checks")
                row = runner.summary_row(update, score, checker, layout, arm)
                runner.compare_to_baseline(row, self.results[0] if self.results else row)
                if row != expected:
                    raise RuntimeError(f"Archived {layout}/{arm} differs from its source metrics")
                self.results.append(row)

            for name in ("summary.json", "active-snapshot.json", "active.gt.ibin"):
                shutil.copy2(archived / name, self.root / name)
            return manifest

        def recycle(self, layout, prefix, placement, directory, guard, arms_done):
            self.case_directory = directory
            self.recycle_receipt = directory / "recycle.json"
            self.status("recycling_finished_index")
            self.recycle_index(
                layout, prefix, placement, directory, guard, arms_done=arms_done, allow_partial=True,
            )
            self.recycle_receipt = None

        def materialize_checkpoint(self):
            """Publish artifact links and placement before making the next attempt resumable."""
            for layout in runner.RUN_LAYOUTS:
                directory = self.root / layout
                directory.mkdir()
                old_placement = archived / layout / "pool-placement.json"
                if old_placement.is_file():
                    shutil.copy2(old_placement, directory / "pool-placement.json")
                for row in self.results:
                    if row["layout"] == layout:
                        arm = row["aggregation"]
                        (directory / arm).symlink_to((archived / layout / arm).resolve(), target_is_directory=True)

        def run_layout(self, layout, lock, guard):
            directory = self.root / layout
            directory.mkdir(exist_ok=True)
            self.current = {"layout": layout}
            self.case_directory = directory
            completed = sum(row["layout"] == layout for row in self.results)
            prefix = f"{self.prefix}_{layout}"
            placement = directory / "pool-placement.json"
            inherited_placement = placement.is_file()
            if inherited_placement:
                self.status("verifying_pool_placement")
                self.wait_clean(guard)
                self.verify_owned_placement(layout, placement)
            elif completed:
                raise RuntimeError(f"Archived {layout} is missing its pool-placement receipt")
            else:
                self.status("checking_import_capacity")
                self.wait_import_capacity(guard, f"{layout}-import-capacity.json")
                self.status("creating_isolated_pools")
                prefix, placement, _ = self.create_pools(directory, layout, guard)

            identity = None
            if completed:
                arm = runner.ARMS[completed - 1][0]
                identity = runner.read(directory / arm / "import.json").get("placement_layout_identity")

            if inherited_placement:
                preserve = self.args.keep_last_index and layout == runner.RUN_LAYOUTS[-1]
                if completed < len(runner.ARMS) or not preserve:
                    cleanup = directory / "interrupted-index"
                    cleanup.mkdir()
                    self.recycle(layout, prefix, placement, cleanup, guard, completed)

            common = ["--keyring", runner.KEY, "--meta-pool", prefix + "_meta",
                      "--owner-pool-prefix", prefix + "_owner_", "--owners", 4,
                      "--points-per-object", self.cfg["points_per_object"]]
            if layout == "metis":
                common += ["--placement-layout", self.layout_path]
            vector = ["--dim", self.cfg["dim"], "--vector-kind", self.cfg["kind"],
                      "--metric", self.cfg["metric"], "--M", self.params["M"]]
            base = ["--input", self.base["path"], "--input-format", self.base["format"],
                    "--num-vectors", self.cfg["count"]]
            for idx, (arm, l1, l2) in enumerate(runner.ARMS[completed:], start=completed):
                self.current = {"layout": layout, "aggregation": arm}
                case_dir = directory / arm
                self.case_directory = case_dir
                case_dir.mkdir()
                self.wait_import_capacity(guard, f"{layout}-{arm}-import-capacity.json")
                imported = self.import_graph(case_dir, layout, placement, common, vector, base, guard)
                if idx and imported != identity:
                    raise RuntimeError(f"Reimported {layout} identity differs from the accepted cases")
                identity = imported
                self.run_arm(case_dir, layout, arm, l1, l2, identity, common, vector, base, guard)
                if idx < len(runner.ARMS) - 1 or layout != runner.RUN_LAYOUTS[-1] or not self.args.keep_last_index:
                    self.recycle(layout, prefix, placement, case_dir, guard, idx + 1)

        def run(self, lock):
            if not archived:
                return super().run(lock)
            self.reuse = "reimport"
            self.status("validating_archived_results")
            manifest = self.load_checkpoint()
            self.status("verifying_frozen_inputs")
            inputs, binaries = self.verify_inputs(), self.freeze_binaries()
            if inputs != manifest["input_sha256"] or binaries != manifest["binary_sha256"]:
                raise RuntimeError("Frozen inputs or binaries changed after the interruption")
            self.materialize_checkpoint()
            runner.write(self.root / "manifest.json", dict(
                manifest,
                start_utc=runner.utc(),
                ceph_versions=runner.ceph_json("versions"),
                resumed_from=str(archived),
                keep_last_index=self.args.keep_last_index,
            ))

            with runner.Guard(self.root / "evidence") as guard:
                self.wait_clean(guard)
                guard._quiet_evidence()
                guard.check()
                for layout in runner.RUN_LAYOUTS:
                    self.run_layout(layout, lock, guard)
            self.current = None
            self.case_directory = None
            self.status("completed")

    return CheckpointMatrix


def main():
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--runner", type=Path, default=DEFAULT_RUNNER)
    parser.add_argument("--resume-from", type=Path)
    options, argv = parser.parse_known_args()
    runner = load_runner(options.runner.resolve())
    archived = options.resume_from.resolve() if options.resume_from else None
    if archived and archived.parent != runner.RESULTS:
        parser.error("--resume-from must identify an experiment under results/")
    if archived and "--preflight" in argv:
        parser.error("--resume-from requires a full continuation run")
    runner.Matrix = checkpoint_matrix(runner, archived)
    sys.argv[1:] = argv
    return runner.main()


if __name__ == "__main__":
    raise SystemExit(main())
