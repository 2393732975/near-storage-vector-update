#!/usr/bin/env python3
"""Resume the six-arm benchmark from accepted cases after Ceph interruptions."""

import argparse
import fcntl
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import time
from datetime import datetime, timezone

from six_arm_recovery_health import RecoveryBlocked, RecoveryPending, recover_health

REPO = Path(__file__).resolve().parents[1]
RESULTS = REPO / "results"
CHECKPOINT = REPO / "scripts/six_arm_checkpoint.py"
ALERT = "BLUESTORE_SLOW_OP_ALERT"
SCRUB_STATES = {"active+clean", "active+clean+scrubbing", "active+clean+scrubbing+deep"}
TRANSIENT_JOURNAL_ERRORS = ("journal could not be read", "journal byte limit exceeded",
                            "journal record budget exceeded", "not quiet across")
BASELINE_WARNINGS = {"LARGE_OMAP_OBJECTS", "MGR_MODULE_ERROR", "POOL_NO_REDUNDANCY"}


def read(path):
    return json.loads(path.read_text())


def now():
    return datetime.now(timezone.utc)


def load_runner(path):
    spec = importlib.util.spec_from_file_location("nsvu_matrix_supervisor_runner", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Supervisor:
    def __init__(self, args):
        self.args = args
        self.root = args.output.resolve()
        if self.root.parent != RESULTS:
            raise ValueError("--output must be a direct child of results/")
        self.root.mkdir(exist_ok=True)
        self.runner = load_runner(args.matrix_runner.resolve())
        self.completed = []

    def status(self, state, **extra):
        self.runner.write(self.root / "status.json", dict(
            state=state, utc=now().isoformat(), completed=self.completed, **extra))

    def health(self):
        status = self.runner.ceph_json("status")
        if status["fsid"] != self.runner.FSID:
            raise RecoveryBlocked("Ceph cluster identity changed")
        checks = self.runner.ceph_json("health", "detail")["checks"]
        states = {row["state_name"] for row in status["pgmap"]["pgs_by_state"]}
        unexpected = set(checks) - BASELINE_WARNINGS - {ALERT}
        if unexpected or not states or states - SCRUB_STATES:
            raise RecoveryBlocked(f"Unexpected Ceph health checks or PG states: {sorted(unexpected)}, {sorted(states)}")
        if ("MGR_MODULE_ERROR" in checks and checks["MGR_MODULE_ERROR"]["summary"]["message"]
                != "Module 'devicehealth' has failed: disk I/O error"):
            raise RecoveryBlocked("Unexpected Ceph manager error")
        return checks, states

    def wait_for_ceph(self, dataset, previous):
        started_waiting = time.monotonic()
        while True:
            try:
                checks, states = self.health()
                if ALERT in checks:
                    self.recover_retained_alert(dataset, previous)
                    continue
                if states == {"active+clean"}:
                    return
                detail = f"Ceph is scrubbing: {sorted(states)}"
            except RecoveryPending as error:
                detail = str(error)
            except (OSError, subprocess.SubprocessError) as error:
                detail = f"Temporary Ceph access failure: {type(error).__name__}"
            if time.monotonic() - started_waiting > 2 * 3600:
                raise RecoveryBlocked(f"Ceph recovery did not settle after 2 hours: {detail}")
            self.status("waiting_for_ceph", dataset=dataset, detail=detail)
            time.sleep(30)

    def recover_retained_alert(self, dataset, previous):
        if previous is None:
            raise RecoveryBlocked("BlueStore alert present without an experiment checkpoint")
        checkpoint = read(previous / "status.json")
        receipt_path = checkpoint.get("recycle_receipt")
        if receipt_path:
            receipt = Path(receipt_path)
            if not receipt.is_absolute():
                receipt = previous / receipt
        else:
            receipts = [p for p in previous.glob("**/recycle.json")
                        if read(p).get("state") == "deleting"]
            receipt = max(receipts, key=lambda p: read(p)["started_utc"], default=None)
        if receipt is None or not receipt.is_file():
            raise RecoveryBlocked("BlueStore alert occurred outside a recorded index recycle")
        receipt = receipt.resolve()
        if previous.resolve() not in receipt.parents:
            raise RecoveryBlocked("Recycle receipt points outside the interrupted attempt")
        cleanup = read(receipt)
        if cleanup.get("state") != "deleting":
            raise RecoveryBlocked("BlueStore alert is outside an interrupted recycle")
        evidence = previous / "evidence/ceph-guard-status.json"
        if not evidence.is_file():
            raise RecoveryBlocked("The interrupted recycle lacks a journal checkpoint")
        layout = cleanup["layout"]
        if layout not in {"modulo", "metis"}:
            raise RecoveryBlocked("Unrecognized layout in interrupted recycle")
        placement = read(previous / layout / "pool-placement.json")
        planned = set(cleanup["objects_planned"])
        scope = {}
        for row in placement:
            if row["pool"] in planned:
                scope.setdefault(row["physical_osd"], []).append(row["pool_id"])
        if not scope or planned - {row["pool"] for row in placement}:
            raise RecoveryBlocked("Recycle scope differs from the pool placement")
        self.status("checking_retained_alert", dataset=dataset, prior=str(previous))
        audit = self.root / f"recovery-{dataset}-{previous.name}.json"
        with (RESULTS / ".high-recall-experiment.lock").open("a+") as experiment_lock:
            try:
                fcntl.flock(experiment_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise RecoveryPending("Another experiment is holding the cluster lock") from error
            recover_health(self.runner.Guard, evidence, set(scope), cleanup["started_utc"], audit,
                           cleanup_ended_utc=checkpoint["updated_utc"], cleanup_pool_ids_by_osd=scope)

    def run_attempt(self, dataset, layout, source, previous):
        stamp = now().strftime("%Y%m%dT%H%M%S%fZ")
        output = RESULTS / f"{dataset}-six-arm-supervised-{stamp}"
        args = [
            sys.executable, "-u", CHECKPOINT, "--runner", self.args.matrix_runner.resolve(),
            dataset, "--output", output, "--layout-dir", layout,
            "--layout-source", source, "--snapshot-qualification", self.args.snapshot_qualification,
            "--index-reuse", "reimport",
        ]
        if previous is not None:
            args += ["--resume-from", previous]
        self.status("running", dataset=dataset, run=str(output), prior=str(previous) if previous else None)
        with (self.root / f"{dataset}-{stamp}.log").open("w") as log:
            result = subprocess.run(args, cwd=REPO, stdout=log, stderr=subprocess.STDOUT)
        status = output / "status.json"
        if not status.is_file():
            raise RecoveryBlocked(f"Benchmark exited with code {result.returncode} before writing status. See {log.name}")
        return output, read(status), result.returncode

    def run_dataset(self, dataset, layout, source, previous):
        retries = 0
        completed_cases = read(previous / "status.json")["completed"] if previous else 0
        while True:
            self.wait_for_ceph(dataset, previous)
            output, state, returncode = self.run_attempt(dataset, layout, source, previous)
            if not returncode and state["state"] == "completed" and state["completed"] == state["expected"] == 6:
                self.completed.append({"dataset": dataset, "run": str(output)})
                return
            error = state.get("error", "Unclassified experiment failure")
            checks, states = self.health()
            has_checkpoint = (output / "manifest.json").is_file()
            if has_checkpoint:
                previous = output
            interrupted_by_scrub = (
                error.startswith("Unexpected placement-group states:")
                and ("scrubbing" in error or states != {"active+clean"}))
            interrupted_by_journal = any(word in error for word in TRANSIENT_JOURNAL_ERRORS)
            if ALERT not in checks and not interrupted_by_scrub and not interrupted_by_journal:
                raise RecoveryBlocked(f"{dataset}: {error}. See {output}/status.json")
            if state["completed"] > completed_cases:
                completed_cases = state["completed"]
                retries = 0
            retries += 1
            if retries > 12:
                raise RecoveryBlocked(f"{dataset}: repeated Ceph interruptions. See {output}/status.json")
            self.status("retry_scheduled", dataset=dataset, run=str(output), error=error, retries=retries)
            time.sleep(30)

    def run(self):
        with (RESULTS / ".six-arm-supervisor.lock").open("a+") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            try:
                for dataset, layout, source in self.args.fixture:
                    previous = self.args.resume_from if dataset == self.args.fixture[0][0] else None
                    self.run_dataset(dataset, Path(layout).resolve(), Path(source).resolve(), previous)
                self.status("completed")
            except (RecoveryBlocked, OSError, ValueError, RuntimeError) as error:
                self.status("stopped", error=str(error))
                raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="Supervisor logs and status under results/")
    parser.add_argument("--matrix-runner", type=Path, required=True, help="Original experimental matrix runner")
    parser.add_argument("--resume-from", type=lambda value: Path(value).resolve())
    parser.add_argument("--snapshot-qualification", type=lambda value: Path(value).resolve(), required=True)
    parser.add_argument("--fixture", nargs=3, action="append", required=True,
                        metavar=("DATASET", "LAYOUT_DIR", "LAYOUT_SOURCE"))
    args = parser.parse_args()
    Supervisor(args).run()


if __name__ == "__main__":
    main()
