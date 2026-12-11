"""Expire an evidenced BlueStore warning between experiment cases."""

from datetime import datetime, timezone
import json
from pathlib import Path
import re
import subprocess
import time


ALERT = "BLUESTORE_SLOW_OP_ALERT"
LIFETIME_OPTION = "bluestore_slow_ops_warn_lifetime"
BASELINE_HEALTH = {"LARGE_OMAP_OBJECTS", "MGR_MODULE_ERROR", "POOL_NO_REDUNDANCY"}
EXISTING_MANAGER_ERROR = "Module 'devicehealth' has failed: disk I/O error"
ZERO_COUNTERS = ("num_ops", "op_wip", "finisher_queue", "read_eio")
CLEANUP_EVENT = re.compile(
    r"bluestore\(/var/lib/ceph/osd/ceph-(?P<osd>\d+)\) "
    r"(?:"
    r"log_latency(?:_fn)? slow operation observed for "
    r"(?:kv_commit|kv_sync|_txc_committed_kv), latency = [0-9.]+s"
    r"(?:, txc = 0x[0-9a-f]+)?"
    r"|log_latency_fn slow operation observed for _remove, latency = [0-9.]+s, "
    r"lat = [0-9]+s cid =(?P<pg_pool>\d+)\.0_head "
    r"oid =#(?P<object_pool>\d+):[^ ]*:::hnsw\.owner\."
    r"(?:data\.[0-9]+|meta):head#"
    r")\s*$"
)


class RecoveryPending(RuntimeError):
    """The cluster or a required read needs time to settle."""


class RecoveryBlocked(RuntimeError):
    """An unsafe or unverified condition prevents experiment recovery."""


def _timestamp(value):
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if stamp.tzinfo is None:
        raise ValueError("Recovery evidence requires timezone-aware times")
    return round(stamp.timestamp() * 1_000_000)


def _write_audit(path, value):
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2) + "\n")
    temporary.replace(path)


def _cleanup_event(event, cleanup_osds, cleanup_start, cleanup_end, pool_ids):
    match = CLEANUP_EVENT.search(event["message"])
    osd = event["osd"]
    if (
        match is None
        or osd not in cleanup_osds
        or int(match["osd"]) != osd
        or not cleanup_start <= event["timestamp_us"] <= cleanup_end
    ):
        return False
    if match["pg_pool"] is None:
        return True
    return match["pg_pool"] == match["object_pool"] and int(match["pg_pool"]) in pool_ids.get(osd, ())


def recover_health(
    guard_type, baseline_evidence, cleanup_osds, cleanup_started_utc, audit_path, *,
    cleanup_ended_utc=None, cleanup_pool_ids_by_osd=None, quiet_seconds=90, expiry_seconds=60,
):
    """Verify a cleanup incident and clear its retained alert under the experiment lock.

    The last successful guard status supplies the journal cursors. The caller
    supplies the observed cleanup interval and the OSDs targeted by that case.
    Only an affected daemon gets a runtime override. Fresh events retain the
    normal alert behavior, and the original lifetime is verified before return.
    """
    guard_globals = guard_type._alert_ids.__globals__
    ceph_command = guard_globals["CEPH"]
    expected_fsid = guard_globals["FSID"]
    expected_osds = set(guard_globals["OSD_HOSTS"])
    evidence = json.loads(Path(baseline_evidence).read_text())
    audit_path = Path(audit_path)
    audit_path.parent.mkdir(parents=True, exist_ok=True)
    cleanup_osds = set(cleanup_osds)
    pool_ids = cleanup_pool_ids_by_osd or {}
    started = _timestamp(cleanup_started_utc)
    ended = _timestamp(cleanup_ended_utc) if cleanup_ended_utc else time.time_ns() // 1000
    anchors = {int(osd): anchor for osd, anchor in evidence["journal_anchors"].items()}
    if (
        set(anchors) != expected_osds
        or any(not all(anchor.get(key) for key in ("boot", "cursor", "invocation"))
               for anchor in anchors.values())
        or not cleanup_osds or cleanup_osds - expected_osds
        or evidence.get("retained_slow_osds") != []
        or evidence.get("new_events") != 0
        or started > ended or ended > time.time_ns() // 1000
        or _timestamp(evidence["utc"]) > ended
        or expiry_seconds < 30 or quiet_seconds < expiry_seconds
    ):
        raise RecoveryBlocked("Cleanup recovery is missing verified scope or journal anchors")

    audit = {
        "fsid": expected_fsid, "source_evidence": str(baseline_evidence),
        "cleanup_started_utc": cleanup_started_utc, "cleanup_ended_utc": cleanup_ended_utc,
        "cleanup_osds": sorted(cleanup_osds), "events": [], "adjusted_osds": [],
        "original_lifetimes": {}, "temporary_lifetime_seconds": expiry_seconds,
        "cleared": False, "restored": True,
    }

    def command(*args):
        return subprocess.check_output([*ceph_command, *args], text=True, timeout=15)

    def check_cluster():
        cluster = json.loads(command("status", "-f", "json"))
        health = json.loads(command("health", "detail", "-f", "json"))["checks"]
        manager = health.get("MGR_MODULE_ERROR")
        if (
            cluster["fsid"] != expected_fsid
            or set(health) - (BASELINE_HEALTH | {ALERT})
            or (manager and manager["summary"]["message"] != EXISTING_MANAGER_ERROR)
        ):
            raise RecoveryBlocked(f"Unexpected Ceph identity or health during recovery: {sorted(health)}")
        states = {row["state_name"] for row in cluster["pgmap"]["pgs_by_state"]}
        if not states:
            raise RecoveryBlocked("Ceph did not report placement group state")
        if states != {"active+clean"}:
            quiet_transitions = {
                "active+clean", "active+clean+scrubbing", "active+clean+scrubbing+deep",
                "active+clean+snaptrim", "active+clean+snaptrim_wait",
            }
            message = f"Ceph placement groups are not settled: {sorted(states)}"
            if states - quiet_transitions:
                raise RecoveryBlocked(message)
            raise RecoveryPending(message)

    class CleanupGuard(guard_type):
        def _admit(self, *_args, **_kwargs):
            self.anchors = anchors
            final_anchors, events, count = self._read_journals()
            audit["events"] = events
            rejected = [event for event in events
                        if not _cleanup_event(event, cleanup_osds, started, ended, pool_ids)]
            if rejected:
                audit["unverified_events"] = rejected
                raise RecoveryBlocked("Journal contains a new event outside the interrupted cleanup")
            observed = self._alert_ids()
            if observed - {event["osd"] for event in events}:
                raise RecoveryBlocked("Retained warning lacks matching cleanup evidence")
            self.anchors = final_anchors
            self.checked = count
            self.reset_warning_osds = observed
            self.check()

    def lifetime(osd):
        return int(json.loads(command("tell", f"osd.{osd}", "config", "get", LIFETIME_OPTION))
                   [LIFETIME_OPTION])

    def sample_idle(guard):
        first = guard._sample()
        deadline = time.monotonic() + quiet_seconds
        while time.monotonic() < deadline:
            time.sleep(min(10, max(0, deadline - time.monotonic())))
            check_cluster()
            guard.check()
            current = guard._sample()
            if current != first or any(row[key] for row in current.values() for key in ZERO_COUNTERS):
                raise RecoveryPending("OSD work or commit counters changed during the quiet interval")
        audit["quiet_samples"] = [first, current]

    def restore(osd, original):
        for attempt in range(3):
            try:
                command("tell", f"osd.{osd}", "config", "unset", LIFETIME_OPTION)
                if lifetime(osd) == original:
                    return None
                error = f"osd.{osd} lifetime still differs from {original}"
            except (OSError, ValueError, subprocess.SubprocessError) as exc:
                error = str(exc)
            if attempt < 2:
                time.sleep(2)
        return error

    def expire(guard):
        osds = sorted(guard._alert_ids())
        originals = audit["original_lifetimes"]
        adjusted = audit["adjusted_osds"]
        for osd in osds:
            originals[osd] = lifetime(osd)
            difference = json.loads(command("tell", f"osd.{osd}", "config", "diff", "-f", "json"))
            if originals[osd] <= expiry_seconds or LIFETIME_OPTION in difference:
                raise RecoveryBlocked(f"Unexpected configured lifetime or override on osd.{osd}")
        try:
            for osd in osds:
                guard.check()
                adjusted.append(osd)
                audit["restored"] = False
                _write_audit(audit_path, audit)
                command("tell", f"osd.{osd}", "config", "set", LIFETIME_OPTION, str(expiry_seconds))
                if lifetime(osd) != expiry_seconds:
                    raise RecoveryBlocked(f"Temporary expiry did not take effect on osd.{osd}")
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline:
                check_cluster()
                guard.check()
                if not guard._alert_ids():
                    audit["cleared"] = True
                    break
                time.sleep(3)
        finally:
            failures = [error for osd in adjusted if (error := restore(osd, originals[osd]))]
            audit["restore_errors"] = failures
            audit["restored"] = not failures
            if failures:
                raise RecoveryBlocked("Failed to restore the configured BlueStore warning lifetime")
        guard.check()
        if not audit["cleared"] or guard._alert_ids():
            raise RecoveryPending("Verified cleanup warning has not expired yet")

    utc = datetime.now(timezone.utc).isoformat()
    audit["utc"] = utc
    try:
        check_cluster()
        with CleanupGuard(audit_path.parent / (audit_path.stem + "-journal")) as guard:
            if guard._alert_ids():
                sample_idle(guard)
                expire(guard)
            else:
                audit["cleared"] = True
        return audit
    except RuntimeError as exc:
        cause = exc.__cause__
        classified = exc if isinstance(exc, (RecoveryBlocked, RecoveryPending)) else cause
        if isinstance(classified, (RecoveryBlocked, RecoveryPending)):
            audit["error"] = str(classified)
            raise classified
        audit["error"] = str(exc)
        # Missing or rotated cursors and unexplained new events must remain visible.
        if str(exc).endswith("journal could not be read"):
            raise RecoveryPending(str(exc)) from exc
        raise RecoveryBlocked(str(exc)) from exc
    except subprocess.SubprocessError as exc:
        audit["error"] = str(exc)
        raise RecoveryPending("Ceph command failed during recovery; verify the audit before retrying") from exc
    finally:
        _write_audit(audit_path, audit)
