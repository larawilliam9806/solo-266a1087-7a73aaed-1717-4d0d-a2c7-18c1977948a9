#!/usr/bin/env python3
"""Delivery self-check for the delta-journal storage change.

Runs, against a real data directory (not mocks):

  1. WRITE VOLUME  random 4096-byte page persisted once; then N times the
     same 16 bytes at a fixed offset are replaced with fresh random content
     and flushed. Counts bytes actually handed to the ``.page`` and
     ``.dlog`` files and compares with N whole-page rewrites. Also checks the
     post-flush size bound ``<page>.page + <page>.dlog <= original full
     page + one page size`` on every iteration.
  2. CHECKPOINT STRESS  small pages with hundreds of patches force many
     journal fold-ins; the size bound is checked after every flush and the
     cumulative write count stays below whole-page-per-flush.
  3. FAULT RETRY  the existing runtime fault switch makes a flush fail; the
     pending page stays dirty/cached and the volume keeps the pre-flush
     version; after clearing the switch the same revision retries OK and a
     restart reads it back.
  4. TORN JOURNAL  a simulated mid-append crash leaves a partial entry; a
     fresh storage instance recovers the last acknowledged complete version.
  5. SIGKILL LOOP  tools/crash_worker.py is killed with SIGKILL repeatedly
     while flushing; after each kill a fresh storage verifies revision
     monotonicity vs the ack log and complete-page readability; a final
     clean worker run closes the volume.

Exit code 0 iff every check passes. Uses only the Python standard library
plus the project's own ``app`` package, so it runs with ``python3`` directly.

Examples:
    python3 tools/verify_delta.py
    python3 tools/verify_delta.py --iterations 100 --crash-rounds 5
"""

from __future__ import annotations

import argparse
import json
import os
import random
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from app.faults import DiskWriteError, FaultController  # noqa: E402
from app.pool import BufferPool  # noqa: E402
from app.storage import HEADER_SIZE, PageStorage, encode_entry  # noqa: E402

PATCH_OFFSET = 1024
PATCH_LEN = 16

CHECKS: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> bool:
    CHECKS.append((name, bool(ok), detail))
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f" -- {detail}" if detail else ""))
    return ok


def section(title: str) -> None:
    print(f"\n{'=' * 72}\n{title}\n{'=' * 72}")


# --------------------------------------------------------------------- 1/2
def scenario_write_volume(data_dir: str, iterations: int) -> bool:
    section(f"1. WRITE VOLUME: {iterations} x same 16 bytes on random 4096B page")
    page_size = 4096
    faults = FaultController()
    storage = PageStorage(data_dir, page_size, faults)
    pool = BufferPool(storage, faults, max_cached_pages=4)

    rng = random.Random(0x5EED)
    original = rng.randbytes(page_size)
    pool.write_page("idx", original)
    pool.flush_page("idx")
    base_file = Path(data_dir) / "idx.page"
    original_base_size = base_file.stat().st_size
    print(f"  random base page persisted: {base_file.name} = {original_base_size} bytes "
          f"(header {HEADER_SIZE} + payload {page_size})")

    pool.reset_write_accounting()
    buf = bytearray(original)
    max_total = 0
    bound_ok = True
    for i in range(1, iterations + 1):
        buf[PATCH_OFFSET : PATCH_OFFSET + PATCH_LEN] = rng.randbytes(PATCH_LEN)
        pool.write_page("idx", bytes(buf))
        fr = pool.flush_page("idx")
        assert fr["newly_flushed_revision"] == i + 1
        info = storage.disk_info("idx")
        max_total = max(max_total, info["total_related_size"])
        if info["total_related_size"] > original_base_size + page_size:
            bound_ok = False
            print(f"    bound violated at iteration {i}: {info['total_related_size']}")

    acc = storage.accounting.snapshot()
    naive = iterations * original_base_size
    ratio = acc["total_bytes"] / naive
    print(f"  iterations N              : {iterations}")
    print(f"  bytes to .dlog (deltas)  : {acc['aux_file_bytes']} "
          f"({acc['delta_entries']} entries)")
    print(f"  bytes to .page (checkpts): {acc['page_file_bytes']} "
          f"({acc['full_page_writes']} full writes, {acc['checkpoints']} checkpoints)")
    print(f"  cumulative page+aux write: {acc['total_bytes']} bytes")
    print(f"  naive N x full page file : {naive} bytes")
    print(f"  reduction ratio          : {ratio:.2%} of whole-page-per-flush "
          f"({(1 - ratio):.1%} less)")
    print(f"  max related file size    : {max_total} bytes; "
          f"bound {original_base_size + page_size}")

    final = storage.read("idx")
    restarted = PageStorage(data_dir, page_size, FaultController()).read("idx")
    ok = True
    ok &= check("cumulative writes < N whole-page files", acc["total_bytes"] < naive,
                f"{acc['total_bytes']} < {naive}")
    ok &= check("cumulative writes < N raw page payloads",
                acc["total_bytes"] < iterations * page_size)
    ok &= check("per-flush file-size bound held after every flush", bound_ok,
                f"max={max_total} <= {original_base_size + page_size}")
    ok &= check("final reconstructed page matches all 16B patches",
                final.data == bytes(buf) and final.revision == iterations + 1,
                f"revision={final.revision}")
    ok &= check("restart reads the same final version",
                restarted.data == bytes(buf) and restarted.revision == iterations + 1)
    return ok


def scenario_checkpoint_stress(base_dir: str) -> bool:
    section("2. CHECKPOINT STRESS: 300 patches on 128B pages (forced fold-ins)")
    page_size = 128
    data_dir = os.path.join(base_dir, "stress")
    faults = FaultController()
    storage = PageStorage(data_dir, page_size, faults)
    pool = BufferPool(storage, faults, 2)
    rng = random.Random(1234)
    buf = bytearray(rng.randbytes(page_size))
    pool.write_page("bound", bytes(buf))
    pool.flush_page("bound")
    original_base = HEADER_SIZE + page_size

    bound_ok = True
    n = 300
    for _ in range(n):
        buf[16:32] = rng.randbytes(16)
        pool.write_page("bound", bytes(buf))
        pool.flush_page("bound")
        info = storage.disk_info("bound")
        if info["total_related_size"] > original_base + page_size:
            bound_ok = False
    acc = storage.accounting.snapshot()
    naive = n * original_base
    print(f"  checkpoints={acc['checkpoints']}, delta entries={acc['delta_entries']}, "
          f"total written={acc['total_bytes']} vs naive={naive} "
          f"({acc['total_bytes'] / naive:.1%})")
    ok = check("size bound held across all checkpoints", bound_ok)
    ok &= check("total writes remain below naive full-page cost",
                acc["total_bytes"] < naive)
    ok &= check("data correct after many fold-ins + restart",
                storage.read("bound").data == bytes(buf)
                and PageStorage(data_dir, page_size, FaultController())
                .read("bound").data == bytes(buf))
    return ok


# --------------------------------------------------------------------- 3
def scenario_fault_retry(base_dir: str) -> bool:
    section("3. FAULT SWITCH: flush failure retains page + pre-flush volume")
    page_size = 4096
    data_dir = os.path.join(base_dir, "fault")
    faults = FaultController()
    storage = PageStorage(data_dir, page_size, faults)
    pool = BufferPool(storage, faults, 2)
    rng = random.Random(99)
    original = rng.randbytes(page_size)
    pool.write_page("p", original)
    pool.flush_page("p")
    base = Path(data_dir) / "p.page"
    base_before = base.read_bytes()

    patch = b"\x7e" * 16
    patched = bytearray(original)
    patched[PATCH_OFFSET : PATCH_OFFSET + 16] = patch
    pool.write_page("p", bytes(patched))

    faults.configure(fail=True)
    failed = False
    try:
        pool.flush_page("p")
    except DiskWriteError:
        failed = True
    faults.configure(fail=False)

    view = pool.read_page("p")
    base_unchanged = base.read_bytes() == base_before
    durable_old = storage.read("p")
    retry = pool.flush_page("p")
    durable_new = storage.read("p")
    restarted = PageStorage(data_dir, page_size, FaultController()).read("p")

    print(f"  failed flush raised DiskWriteError : {failed}")
    print(f"  cached page after failure          : rev={view['revision']} "
          f"flushed={view['flushed_revision']} dirty={view['dirty']}")
    print(f"  base file bytes unchanged          : {base_unchanged}")
    print(f"  disk version while faulted         : rev={durable_old.revision} "
          f"patch@1024={durable_old.data[1024:1040].hex()}")
    print(f"  retry newly_flushed_revision       : {retry['newly_flushed_revision']}")
    print(f"  disk after retry / after restart  : rev={durable_new.revision} / "
          f"{restarted.revision}")

    ok = check("fault switch makes flush fail", failed)
    ok &= check("pending revision retained in cache for retry",
                view["revision"] == 2 and view["flushed_revision"] == 1 and view["dirty"])
    ok &= check("original volume keeps pre-flush BP01 version",
                base_unchanged and durable_old.revision == 1
                and durable_old.data == original)
    ok &= check("retry after fault clears commits the preserved revision",
                retry["newly_flushed_revision"] == 2
                and durable_new.data == bytes(patched))
    ok &= check("restart after retry serves the new version",
                restarted.data == bytes(patched) and restarted.revision == 2)
    return ok


# --------------------------------------------------------------------- 4
def scenario_torn_tail(base_dir: str) -> bool:
    section("4. TORN JOURNAL: partial append from a killed writer")
    page_size = 256
    data_dir = os.path.join(base_dir, "torn")
    storage = PageStorage(data_dir, page_size, FaultController())
    v1 = random.Random(1).randbytes(page_size)
    storage.write("p", 1, v1)
    v2 = bytearray(v1)
    v2[80:96] = b"2" * 16
    storage.write("p", 2, bytes(v2))
    torn = encode_entry(3, [(80, b"3" * 16)])[:11]
    with open(Path(data_dir) / "p.dlog", "ab") as fh:
        fh.write(torn)
        fh.flush()
        os.fsync(fh.fileno())

    recovered = PageStorage(data_dir, page_size, FaultController()).read("p")
    print(f"  recovered revision={recovered.revision} (last acknowledged=2)")
    ok = check("torn tail ignored; last complete version recovered",
               recovered.revision == 2 and recovered.data == bytes(v2))

    pool = BufferPool(PageStorage(data_dir, page_size, FaultController()),
                      FaultController(), 2)
    v3 = bytearray(v2)
    v3[80:96] = b"3" * 16
    pool.write_page("p", bytes(v3))
    pool.flush_page("p")
    repaired = PageStorage(data_dir, page_size, FaultController()).read("p")
    ok &= check("next flush repairs tail and commits rev 3",
                repaired.revision == 3 and repaired.data == bytes(v3))
    return ok


# --------------------------------------------------------------------- 5
def scenario_sigkill(base_dir: str, rounds: int) -> bool:
    section(f"5. REAL SIGKILL LOOP: {rounds} kill rounds against one volume")
    if rounds <= 0:
        print("  skipped (--crash-rounds 0)")
        return True
    data_dir = os.path.join(base_dir, "kill")
    os.makedirs(data_dir, exist_ok=True)
    acks = os.path.join(base_dir, "acks.log")
    intents = os.path.join(base_dir, "intents.log")
    worker = PROJECT_ROOT / "tools" / "crash_worker.py"

    def last_ack():
        last = None
        p = Path(acks)
        if p.exists():
            for line in p.read_text().splitlines():
                try:
                    last = json.loads(line)
                except json.JSONDecodeError:
                    pass
        return last

    ok = True
    for round_no in range(rounds):
        proc = subprocess.Popen(
            [sys.executable, str(worker), "--data-dir", data_dir,
             "--acks", acks, "--intents", intents, "--round", str(round_no)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        time.sleep(0.25 + 0.1 * round_no)
        proc.kill()
        _, err = proc.communicate(timeout=10)
        killed = proc.returncode == -9
        recovered = PageStorage(data_dir, 4096, FaultController()).read("crashpage")
        ack = last_ack()
        rev_ok = ack is None or recovered.revision >= ack["rev"]
        patch_ok = True
        if ack is not None and recovered.revision == ack["rev"]:
            patch_ok = recovered.data[1024:1040].hex() == ack["patch"]
        round_ok = killed and rev_ok and patch_ok and len(recovered.data) == 4096
        ok &= round_ok
        print(f"  round {round_no + 1}/{rounds}: SIGKILL={killed}, "
              f"last_ack_rev={ack['rev'] if ack else '-'}, "
              f"recovered_rev={recovered.revision}, "
              f"monotonic={rev_ok}, exact_ack_version={patch_ok}")
        if err.strip():
            print(f"    worker stderr: {err.decode(errors='replace').strip()[:300]}")

    # Final clean run completes the volume and its summary must match.
    proc = subprocess.run(
        [sys.executable, str(worker), "--data-dir", data_dir,
         "--acks", acks, "--intents", intents, "--count", "5"],
        capture_output=True, text=True, timeout=30, check=False,
    )
    if proc.returncode != 0:
        print(f"  final clean worker failed: {proc.stderr}")
        return check("final clean worker run completes", False)
    final = json.loads(proc.stdout.strip().splitlines()[-1])
    recovered = PageStorage(data_dir, 4096, FaultController()).read("crashpage")
    clean_ok = recovered.revision == final["rev"] and \
        recovered.data[1024:1040].hex() == final["patch"]
    ok &= check("final clean run + restart read match worker summary", clean_ok,
                f"rev={recovered.revision}")
    return ok


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iterations", type=int, default=64)
    parser.add_argument("--crash-rounds", type=int, default=4)
    parser.add_argument("--data-dir", default=None,
                        help="keep data under this directory (default: temp dir)")
    args = parser.parse_args()

    base_dir = args.data_dir or tempfile.mkdtemp(prefix="bp-delta-verify-")
    os.makedirs(base_dir, exist_ok=True)
    print(f"Data directory: {base_dir}")
    print(f"Python: {sys.version.split()[0]}  Project: {PROJECT_ROOT}")

    results = [
        scenario_write_volume(os.path.join(base_dir, "volume"), args.iterations),
        scenario_checkpoint_stress(base_dir),
        scenario_fault_retry(base_dir),
        scenario_torn_tail(base_dir),
        scenario_sigkill(base_dir, args.crash_rounds),
    ]

    section("SUMMARY")
    failed = [name for name, ok, _ in CHECKS if not ok]
    for name, ok, detail in CHECKS:
        print(f"  {'PASS' if ok else 'FAIL'}  {name}")
    print(f"\n{len(CHECKS) - len(failed)}/{len(CHECKS)} checks passed")
    if args.data_dir is None:
        print(f"(temp data retained at {base_dir} for inspection)")
    if all(results) and not failed:
        print("DELTA STORAGE SELF-CHECK: OK")
        return 0
    print("DELTA STORAGE SELF-CHECK: FAILED")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
