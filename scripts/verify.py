#!/usr/bin/env python3

import argparse
import contextlib
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
import uuid


RUNTIME_VERSION = "7.1.6"
FILE_LIMIT = 16384
TIKV_CONFIG = """[storage]
reserve-space = "0MiB"
reserve-raft-space = "0MiB"

[storage.block-cache]
capacity = "512MiB"

[raftdb]
max-open-files = 1024

[raft-engine]
purge-threshold = "256MB"
target-file-size = "32MB"
"""
PHASE_B_BINARIES = (
    "tikv_native_unique_id_wire_test",
    "tikv_native_mixed_read_test",
)
WIRE_FILTERSET = " | ".join(f"binary({name})" for name in PHASE_B_BINARIES)
PHASE_A_FILTERSET = f"not ({WIRE_FILTERSET})"

PHASE_A_CASES = {
    "native_reads_forty_one_mib_records_through_byte_bounded_requests",
    "native_index_entries_of_a_large_record_hold_full_copies_keys_only_and_parts",
    "native_a_save_under_the_bound_commits_its_copies_and_a_larger_one_is_refused_before_writing",
    "native_scan_with_large_pending_writes_and_deletes_chunks_on_message_limit",
    "native_queue_pulls_and_acks_sixteen_one_mib_events",
    "native_a_queue_handler_acks_its_own_pending_row_inside_its_transaction",
    "native_a_duplicate_delivery_conflicts_on_the_pending_row_and_its_retry_skips",
    "native_a_rolled_back_handler_transaction_leaves_its_row_pending_for_redelivery",
    "native_ack_in_tx_refuses_an_undelivered_event_a_row_of_another_queue_and_a_row_of_another_event",
    "native_every_read_for_share_or_for_update_in_a_writing_transaction_conflicts_with_an_update_of_its_record",
    "native_index_reads_scans_and_misses_add_no_guard",
    "native_two_transactions_reading_the_same_twenty_records_conflict_about_one_time_in_sixty_four",
    "native_a_changed_name_refuses_only_the_saves_that_share_it_meanwhile",
    "native_two_reads_for_update_of_one_record_always_conflict_and_the_retry_passes",
    "native_a_read_for_share_and_a_read_for_update_of_one_record_commit_together_in_either_order",
    "native_writers_that_read_one_record_unguarded_never_conflict",
    "native_an_unguarded_read_conflicts_with_no_update_or_remove_of_its_record",
    "native_an_unguarded_read_cancels_no_guard_of_its_transaction",
    "native_an_update_and_a_remove_conflict_with_reads_for_share_and_for_update_in_either_order",
    "native_a_transaction_that_writes_nothing_adds_no_guard_and_a_read_for_update_counts_as_a_write",
    "native_a_retry_starts_without_the_guards_of_the_attempt_before",
    "native_a_new_holder_and_a_delete_of_the_record_it_names_conflict_in_either_order",
    "native_concurrent_claims_of_one_unique_value_conflict_and_the_retry_is_refused",
    "native_unique_values_differing_only_by_case_or_spacing_coexist_and_are_found_exactly",
    "native_a_note_whose_key_holds_a_live_lock_waits_for_it_like_a_single_read",
    "native_a_key_a_batch_read_did_not_find_is_answered_from_memory_while_a_lock_sits_on_it",
    "native_a_batch_read_keeps_the_writes_and_locks_of_its_own_transaction",
    "native_a_create_sends_no_read_while_a_lock_sits_on_its_row",
    "native_an_update_sends_no_read_while_a_lock_sits_on_its_row",
    "native_a_batch_read_that_meets_a_lock_whose_primary_was_never_written_passes_it_once_its_lifetime_ends",
    "native_a_single_read_that_meets_a_lock_whose_primary_was_never_written_passes_it_once_its_lifetime_ends",
    "native_a_scan_that_meets_a_lock_whose_primary_was_never_written_passes_it_once_its_lifetime_ends",
    "native_a_create_that_meets_a_lock_whose_primary_was_never_written_passes_it_once_its_lifetime_ends",
    "native_an_id_only_unique_entry_holds_the_record_id_and_concurrent_claims_conflict",
    "native_a_key_change_frees_the_old_value_of_an_id_only_unique_index",
    "native_an_index_rebuild_writes_id_only_unique_entries_and_refuses_two_holders",
}

PHASE_B_CASES = {
    "native_mixed_reads_share_a_request_and_preserve_guards_and_pending_writes",
    "native_clean_snapshot_read_cache_hits_and_invalidates_on_write",
    "native_the_bytes_of_an_id_lookup_stay_flat_while_the_record_grows",
}


def write_json(path, value):
    temporary = path.with_suffix(path.suffix + ".pending")
    temporary.write_text(json.dumps(value, indent=2) + "\n")
    temporary.replace(path)


def require_nextest_cases(output, cases):
    passed = set(re.findall(r"^\s*PASS\s+\[[^\]]+\]\s+\S+\s+(\S+)$", output, re.MULTILINE))
    if not cases <= passed:
        raise RuntimeError(f"Mandatory cases did not pass: {sorted(cases - passed)}")
    summaries = re.findall(
        r"^\s*Summary\s+\[[^\]]+\]\s+(\d+)\s+tests?\s+run:\s+(\d+)\s+passed(.*)$",
        output,
        re.MULTILINE,
    )
    if len(summaries) != 1:
        raise RuntimeError("Expected a single nextest summary line")
    ran, ok, rest = summaries[0]
    ran_count = int(ran)
    ok_count = int(ok)
    if ran_count == 0 or ok_count != ran_count or "failed" in rest or "timed out" in rest:
        raise RuntimeError(
            f"Verification requires every selected case to pass with zero failures: {summaries[0]}"
        )
    return ran_count


def parse_nextest_list(output):
    for line in output.splitlines():
        line = line.strip()
        if line.startswith("{") and '"rust-suites"' in line:
            data = json.loads(line)
            ignored = [
                f"{suite_name}::{test_name}"
                for suite_name, suite in data["rust-suites"].items()
                for test_name, case in suite.get("testcases", {}).items()
                if case.get("ignored")
            ]
            if ignored:
                raise RuntimeError(f"Ignored tests are forbidden: {ignored}")
            return int(data["test-count"])
    raise RuntimeError("Could not parse cargo nextest list JSON output")


def runtime_binary(path, name):
    if not path:
        raise RuntimeError(
            f"Tito verification needs the {name} {RUNTIME_VERSION} binary: pass --{name} or set "
            f"TITO_VERIFY_{name.upper()}"
        )
    binary = Path(path)
    if not binary.is_absolute() or not binary.is_file() or not os.access(binary, os.X_OK):
        raise RuntimeError(f"The {name} binary is missing or not executable: {binary}")
    version = subprocess.run(
        [str(binary), "--version"], capture_output=True, text=True, timeout=30, env={}
    )
    if version.returncode or RUNTIME_VERSION not in version.stdout:
        raise RuntimeError(f"The {name} binary {binary} is not version {RUNTIME_VERSION}")
    return binary


def raise_file_limit():
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    wanted = FILE_LIMIT if hard == resource.RLIM_INFINITY else min(hard, FILE_LIMIT)
    if soft != resource.RLIM_INFINITY and soft < wanted:
        resource.setrlimit(resource.RLIMIT_NOFILE, (wanted, hard))


def source_hashes(root):
    paths = {
        root / "Cargo.toml",
        root / "Cargo.lock",
        root / "scripts/verify.py",
        root / "scripts/wire.py",
    }
    for directory in ["src", "tests", "examples"]:
        paths.update(
            path
            for path in (root / directory).rglob("*")
            if path.is_file()
            and path.suffix in {".rs", ".toml"}
            and "target" not in path.relative_to(root).parts
        )
    return {
        str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(paths)
    }


def cargo_target(root):
    declared = os.environ.get("CARGO_TARGET_DIR")
    path = Path(declared) if declared else root / "target"
    if not path.is_absolute():
        raise RuntimeError("An explicitly selected Cargo cache must be an absolute path")
    return path


class OwnedRuntime:
    def __init__(self, artifacts, run_id, binaries, use_wire=False):
        self.artifacts = artifacts
        self.run_id = run_id
        self.binaries = binaries
        self.use_wire = use_wire
        self.processes = []
        self.data = None
        self.endpoint = None
        self.wire = None
        self.cleanup_attempts = []
        self.artifacts.mkdir(mode=0o700)
        self.persist()

    def persist(self, **extra):
        write_json(
            self.artifacts / "runtime.json",
            {
                "run_id": self.run_id,
                "use_wire": self.use_wire,
                "binaries": {name: str(path) for name, path in self.binaries.items()},
                "data": str(self.data) if self.data else None,
                "processes": [
                    {key: value for key, value in entry.items() if key != "process"}
                    for entry in self.processes
                ],
                "endpoint": self.endpoint,
                "wire": self.wire,
                "cleanup_attempts": self.cleanup_attempts,
                **extra,
            },
        )

    def start_process(self, name, binary, arguments):
        log = self.artifacts / f"{name}.log"
        entry = {"name": name, "pid": None, "arguments": [str(binary), *arguments], "log": str(log)}
        self.processes.append(entry)
        with log.open("wb") as output:
            entry["process"] = subprocess.Popen(
                [str(binary), *arguments],
                cwd=self.data,
                env={},
                stdin=subprocess.DEVNULL,
                stdout=output,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        entry["pid"] = entry["process"].pid
        self.persist()

    def start(self):
        self.data = Path(tempfile.mkdtemp(prefix=f"{self.run_id}-"))
        self.persist()
        port_count = 6 if self.use_wire else 4
        with contextlib.ExitStack() as reservations:
            ports = []
            for _ in range(port_count):
                listener = reservations.enter_context(socket.socket())
                listener.bind(("127.0.0.1", 0))
                ports.append(listener.getsockname()[1])
        client, peer, store, status = ports[:4]
        self.endpoint = f"http://127.0.0.1:{client}"
        name = f"{self.run_id}-pd"
        self.persist()
        self.start_process(
            name,
            self.binaries["pd"],
            [
                f"--name={name}",
                f"--data-dir={self.data / name}",
                f"--client-urls={self.endpoint}",
                f"--advertise-client-urls={self.endpoint}",
                f"--peer-urls=http://127.0.0.1:{peer}",
                f"--advertise-peer-urls=http://127.0.0.1:{peer}",
                f"--initial-cluster={name}=http://127.0.0.1:{peer}",
            ],
        )
        self.wait_member(name)
        if self.use_wire:
            wire, stats = ports[4], ports[5]
            self.wire = f"127.0.0.1:{stats}"
            self.start_process(
                f"{self.run_id}-wire",
                Path(sys.executable),
                [
                    "-I",
                    str(Path(__file__).resolve().parent / "wire.py"),
                    f"--listen={wire}",
                    f"--target={store}",
                    f"--stats={stats}",
                ],
            )
            advertise = f"127.0.0.1:{wire}"
        else:
            self.wire = None
            advertise = f"127.0.0.1:{store}"
        config = self.data / "tikv.toml"
        config.write_text(TIKV_CONFIG)
        self.start_process(
            f"{self.run_id}-tikv",
            self.binaries["tikv"],
            [
                f"--config={config}",
                f"--pd={self.endpoint}",
                f"--addr=127.0.0.1:{store}",
                f"--advertise-addr={advertise}",
                f"--status-addr=127.0.0.1:{status}",
                f"--advertise-status-addr=127.0.0.1:{status}",
                f"--data-dir={self.data / 'tikv'}",
            ],
        )
        self.wait_store(advertise)

    def exited(self):
        return [
            entry["name"]
            for entry in self.processes
            if "process" in entry and entry["process"].poll() is not None
        ]

    def wait(self, path, predicate):
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            stopped = self.exited()
            if stopped:
                raise RuntimeError(f"Owned {self.run_id} process exited before it was ready: {stopped}")
            try:
                with opener.open(self.endpoint + path, timeout=2) as response:
                    data = json.loads(response.read(65537))
                if predicate(data):
                    return
            except (OSError, ValueError, KeyError, TypeError):
                pass
            time.sleep(0.2)
        raise RuntimeError(f"Owned {self.run_id} did not become ready for {path}")

    def wait_member(self, name):
        cluster_id = None

        def ready(data):
            nonlocal cluster_id
            if cluster_id is None and data["header"]["cluster_id"] > 0:
                cluster_id = data["header"]["cluster_id"]
            return (
                data["header"]["cluster_id"] == cluster_id
                and [member["name"] for member in data["members"]] == [name]
                and data["leader"]["member_id"] == data["etcd_leader"]["member_id"]
                and [url for member in data["members"] for url in member["client_urls"]]
                == [self.endpoint]
            )

        self.wait("/pd/api/v1/members", ready)

    def wait_store(self, address):
        self.wait(
            "/pd/api/v1/stores",
            lambda data: any(
                entry["store"]["address"] == address
                and entry["store"]["state_name"] == "Up"
                for entry in data["stores"]
            ),
        )

    def close(self):
        failures = []
        for entry in reversed(self.processes):
            process = entry.get("process")
            if process is None:
                continue
            try:
                if process.poll() is None:
                    os.killpg(process.pid, signal.SIGTERM)
                    try:
                        process.wait(timeout=30)
                    except subprocess.TimeoutExpired:
                        os.killpg(process.pid, signal.SIGKILL)
                        process.wait(timeout=30)
                entry["exit_code"] = process.returncode
                log = Path(entry["log"])
                if log.exists():
                    entry["log_sha256"] = hashlib.sha256(log.read_bytes()).hexdigest()
            except Exception as error:
                failures.append(f"Process stop failed for {entry['name']}: {error}")
        running = [
            entry["name"]
            for entry in self.processes
            if "process" in entry and entry["process"].poll() is None
        ]
        if self.data is not None:
            try:
                shutil.rmtree(self.data)
            except FileNotFoundError:
                pass
            except Exception as error:
                failures.append(f"Data folder removal failed for {self.data}: {error}")
        remaining_data = self.data is not None and self.data.exists()
        cleanup = {
            "verified": not failures and not running and not remaining_data,
            "failures": failures,
            "running_processes": running,
            "remaining_data": remaining_data,
        }
        self.cleanup_attempts.append(cleanup)
        self.persist(cleanup=cleanup)
        if failures or running or remaining_data:
            raise RuntimeError(f"Owned runtime cleanup failed; inspect {self.artifacts / 'runtime.json'}")


class Verification:
    def __init__(self, root, binaries):
        self.root = root
        self.binaries = binaries
        self.run_id = "run-tito-" + uuid.uuid4().hex[:16]
        self.artifacts = root / "target/native-test-runs" / self.run_id
        self.artifacts.mkdir(parents=True, mode=0o700)
        self.inputs = source_hashes(root)
        write_json(self.artifacts / "inputs.json", self.inputs)
        self.environment = os.environ.copy()
        for key in list(self.environment):
            if key.startswith(("CARGO_MANIFEST_", "CARGO_PKG_")) or key in {
                "TITO_NATIVE_PD_URI", "TITO_NATIVE_RUN_ID", "TITO_NATIVE_WIRE_URI"
            }:
                self.environment.pop(key)
        jobs = str(min(os.cpu_count() or 4, 8))
        self.environment["CARGO_BUILD_JOBS"] = jobs
        self.environment["PAGER"] = "cat"
        self.environment["CARGO_TERM_COLOR"] = "never"
        self.environment["CARGO_TARGET_DIR"] = str(cargo_target(root))
        self.test_threads = jobs
        self.phases = []
        self.current = None
        self.runtime = None

    def assert_inputs(self):
        if source_hashes(self.root) != self.inputs:
            raise RuntimeError("Verification inputs changed during the command")

    def command(self, phase, arguments, environment=None, timeout=None):
        self.assert_inputs()
        path = self.artifacts / f"{phase}.log"
        entry = {"phase": phase, "arguments": arguments, "started_at": time.time(), "log": str(path)}
        self.phases.append(entry)
        write_json(self.artifacts / "phases.json", self.phases)
        print(f"{phase}: {path}", flush=True)
        try:
            with path.open("wb") as output:
                self.current = subprocess.Popen(
                    arguments,
                    cwd=self.root,
                    env=environment or self.environment,
                    stdout=output,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                )
                code = self.current.wait(timeout=timeout)
        except BaseException:
            if self.current and self.current.poll() is None:
                os.killpg(self.current.pid, signal.SIGTERM)
                try:
                    self.current.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    os.killpg(self.current.pid, signal.SIGKILL)
                    self.current.wait()
            raise
        finally:
            self.current = None
            entry["finished_at"] = time.time()
            write_json(self.artifacts / "phases.json", self.phases)
        entry["exit_code"] = code
        write_json(self.artifacts / "phases.json", self.phases)
        if code:
            raise RuntimeError(f"{phase} failed with exit {code}; inspect {path}")
        self.assert_inputs()
        return path.read_text()

    def run_phase(self, phase, use_wire, filterset, test_threads, cases):
        self.runtime = OwnedRuntime(
            self.artifacts / f"runtime-{phase}",
            f"{self.run_id}-{phase}",
            self.binaries,
            use_wire=use_wire,
        )
        try:
            self.runtime.start()
            environment = {
                **self.environment,
                "TITO_NATIVE_PD_URI": self.runtime.endpoint.removeprefix("http://"),
                "TITO_NATIVE_RUN_ID": self.run_id,
            }
            if use_wire:
                environment["TITO_NATIVE_WIRE_URI"] = self.runtime.wire
            output = self.command(
                f"tito-{phase}",
                [
                    "cargo",
                    "nextest",
                    "run",
                    "--no-pager",
                    "--locked",
                    "--offline",
                    "--all-targets",
                    "--show-progress=none",
                    "--status-level=pass",
                    "--final-status-level=slow",
                    "--test-threads",
                    str(test_threads),
                    "-E",
                    filterset,
                ],
                environment,
            )
            return require_nextest_cases(output, cases)
        finally:
            self.runtime.close()
            self.runtime = None

    def verify(self):
        started = time.monotonic()
        self.command(
            "tito-build",
            ["cargo", "nextest", "run", "--no-pager", "--locked", "--offline", "--all-targets", "--no-run"],
        )
        listed_output = self.command(
            "tito-list",
            [
                "cargo",
                "nextest",
                "list",
                "--no-pager",
                "--locked",
                "--offline",
                "--all-targets",
                "--message-format",
                "json",
            ],
        )
        total_listed = parse_nextest_list(listed_output)
        ran_a = self.run_phase(
            "direct",
            use_wire=False,
            filterset=PHASE_A_FILTERSET,
            test_threads=self.test_threads,
            cases=PHASE_A_CASES,
        )
        ran_b = self.run_phase(
            "wire",
            use_wire=True,
            filterset=WIRE_FILTERSET,
            test_threads=1,
            cases=PHASE_B_CASES,
        )
        if ran_a + ran_b != total_listed:
            raise RuntimeError(
                f"Phase A ({ran_a}) + Phase B ({ran_b}) did not cover all {total_listed} listed tests"
            )
        elapsed = time.monotonic() - started
        print(
            f"Complete Tito verification passed ({ran_a} direct + {ran_b} wire = {total_listed} tests in {elapsed:.1f}s); evidence: {self.artifacts}",
            flush=True,
        )


def interrupted(_signal, _frame):
    raise KeyboardInterrupt


def main():
    parser = argparse.ArgumentParser(description="Complete Tito verification on owned PD and TiKV processes")
    parser.add_argument("--pd", default=os.environ.get("TITO_VERIFY_PD"))
    parser.add_argument("--tikv", default=os.environ.get("TITO_VERIFY_TIKV"))
    arguments = parser.parse_args()
    binaries = {
        "pd": runtime_binary(arguments.pd, "pd"),
        "tikv": runtime_binary(arguments.tikv, "tikv"),
    }
    os.umask(0o077)
    raise_file_limit()
    root = Path(__file__).resolve().parents[1]
    target = cargo_target(root)
    target.mkdir(parents=True, exist_ok=True)
    with (target / "native-verification.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("Another verification command owns this Tito checkout")
        signal.signal(signal.SIGINT, interrupted)
        signal.signal(signal.SIGTERM, interrupted)
        verification = Verification(root, binaries)
        try:
            verification.verify()
        finally:
            signal.signal(signal.SIGINT, signal.SIG_IGN)
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
            if verification.runtime is not None:
                verification.runtime.close()


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, KeyboardInterrupt, subprocess.TimeoutExpired) as error:
        print(f"Tito verification refused: {error}", file=sys.stderr)
        sys.exit(1)
