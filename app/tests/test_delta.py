"""Delta-journal storage: write amplification, size bound, compatibility,
failure retry and crash recovery.

The headline scenario mirrors the delivery demo: a page filled with random
content is already durable as a full BP01 page; then the same 16 bytes at one
fixed offset are replaced with different random content and flushed N times.
The cumulative bytes written to the ``.page`` and ``.dlog`` files must be far
below N full-page writes, and the page's files must never exceed the original
full-page file plus one page size after a successful flush.
"""

from __future__ import annotations

import base64
import json
import os
import random
import subprocess
import sys
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.faults import DiskWriteError, FaultController
from app.main import create_app
from app.pool import BufferPool
from app.storage import (
    HEADER,
    HEADER_SIZE,
    MAGIC,
    PageStorage,
    encode_entry,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CRASH_WORKER = PROJECT_ROOT / "tools" / "crash_worker.py"

PATCH_OFFSET = 1024
PATCH_LEN = 16


def _random_page(size: int, seed: int) -> bytes:
    return random.Random(seed).randbytes(size)


def _make_stack(tmp_path, page_size: int = 4096, max_cached: int = 4, **fault_kw):
    faults = FaultController(**fault_kw)
    storage = PageStorage(str(tmp_path / "data"), page_size, faults)
    pool = BufferPool(storage, faults, max_cached)
    return pool, faults, storage


# ------------------------------------------------------------- headline demo
def test_same_16_bytes_changes_write_only_deltas(tmp_path):
    page_size = 4096
    pool, _faults, storage = _make_stack(tmp_path, page_size=page_size)
    rng = random.Random(20261203)
    original = _random_page(page_size, seed=1)

    # Random-content page is persisted once as a complete full page.
    pool.write_page("idx", original)
    first = pool.flush_page("idx")
    assert first["newly_flushed_revision"] == 1
    base_path = tmp_path / "data" / "idx.page"
    original_base_size = base_path.stat().st_size
    assert original_base_size == HEADER_SIZE + page_size
    assert not (tmp_path / "data" / "idx.dlog").exists()

    # Measure only the N repeated same-location 16-byte patch flushes.
    pool.reset_write_accounting()
    n = 32
    buf = bytearray(original)
    for i in range(1, n + 1):
        buf[PATCH_OFFSET : PATCH_OFFSET + PATCH_LEN] = rng.randbytes(PATCH_LEN)
        wr = pool.write_page("idx", bytes(buf))
        assert wr["revision"] == i + 1
        fr = pool.flush_page("idx")
        assert fr["newly_flushed_revision"] == i + 1
        # Size invariant after every successful flush.
        info = storage.disk_info("idx")
        assert info["total_related_size"] <= original_base_size + page_size

    acc = storage.accounting.snapshot()
    naive_bytes = n * original_base_size
    assert acc["write_calls"] == n
    assert acc["delta_entries"] == n
    assert acc["page_file_bytes"] == 0  # no checkpoint needed at this volume
    assert acc["aux_file_bytes"] > 0
    # The whole point: cumulative page+aux writes are a small fraction of
    # rewriting the full page on every flush (observed ~1-2%).
    assert acc["total_bytes"] < naive_bytes // 20, (acc, naive_bytes)
    assert acc["total_bytes"] < n * page_size  # even below N * raw payload

    on_disk = storage.read("idx")
    assert on_disk.revision == n + 1
    assert on_disk.data == bytes(buf)
    info = storage.disk_info("idx")
    assert info["aux_file_size"] == acc["aux_file_bytes"]
    assert info["total_related_size"] <= original_base_size + page_size

    # A brand-new process over the same volume reads the final version.
    storage2 = PageStorage(str(tmp_path / "data"), page_size, FaultController())
    restarted = storage2.read("idx")
    assert restarted.revision == n + 1
    assert restarted.data == bytes(buf)


def test_size_bound_holds_through_many_checkpoints(tmp_path):
    page_size = 128
    pool, _, storage = _make_stack(tmp_path, page_size=page_size)
    rng = random.Random(77)
    buf = bytearray(rng.randbytes(page_size))
    pool.write_page("bound", bytes(buf))
    pool.flush_page("bound")
    original_base_size = HEADER_SIZE + page_size

    n = 300
    patches = []
    for i in range(n):
        patch = rng.randbytes(PATCH_LEN)
        patches.append(patch)
        buf[16:32] = patch
        pool.write_page("bound", bytes(buf))
        pool.flush_page("bound")
        info = storage.disk_info("bound")
        # After every successful flush: base file + journal <= original
        # full-page file plus exactly one page size.
        assert info["page_file_size"] + info["aux_file_size"] <= (
            original_base_size + page_size
        )

    acc = storage.accounting.snapshot()
    assert acc["checkpoints"] > 5  # journal folded repeatedly
    assert acc["delta_entries"] == n
    naive = n * original_base_size
    # Even with frequent tiny-page checkpoints, total bytes written to the
    # page + auxiliary files stays below the naive whole-page-per-flush cost.
    assert acc["total_bytes"] < naive, (acc["total_bytes"], naive)
    assert storage.read("bound").data == bytes(buf)

    storage2 = PageStorage(str(tmp_path / "data"), page_size, FaultController())
    assert storage2.read("bound").data == bytes(buf)
    assert storage2.read("bound").revision == n + 1


# ------------------------------------------------------------- compatibility
def test_legacy_bp01_volume_without_journal_still_reads_and_extends(tmp_path):
    page_size = 256
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    legacy_payload = bytes((i * 13 + 5) & 0xFF for i in range(page_size))
    (data_dir / "legacy.page").write_bytes(
        HEADER.pack(MAGIC, 7, page_size) + legacy_payload
    )

    storage = PageStorage(str(data_dir), page_size, FaultController())
    stored = storage.read("legacy")
    assert stored.revision == 7 and stored.data == legacy_payload

    pool = BufferPool(storage, FaultController(), 2)
    view = pool.read_page("legacy")
    assert view["revision"] == 7 and view["flushed_revision"] == 7
    assert view["data"] == legacy_payload and view["dirty"] is False

    # First new-format flush appends a delta journal on top of the old base.
    new_buf = bytearray(legacy_payload)
    new_buf[40:56] = b"X" * 16
    pool.write_page("legacy", bytes(new_buf))
    result = pool.flush_page("legacy")
    assert result["newly_flushed_revision"] == 8

    # The legacy base file itself is still a valid BP01 image at revision 7.
    base_blob = (data_dir / "legacy.page").read_bytes()
    magic, rev, size = HEADER.unpack(base_blob[:HEADER_SIZE])
    assert (magic, rev, size) == (MAGIC, 7, page_size)
    assert base_blob[HEADER_SIZE:] == legacy_payload
    assert (data_dir / "legacy.dlog").exists()

    restarted = PageStorage(str(data_dir), page_size, FaultController()).read("legacy")
    assert restarted.revision == 8 and restarted.data == bytes(new_buf)


def test_legacy_volume_works_over_http_api(tmp_path):
    page_size = 128
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    payload = random.Random(9).randbytes(page_size)
    (data_dir / "oldvol.page").write_bytes(HEADER.pack(MAGIC, 3, page_size) + payload)

    settings = Settings(
        page_size=page_size,
        max_cached_pages=2,
        data_dir=str(data_dir),
        write_delay_seconds=0.0,
        write_fail=False,
    )
    app = create_app(settings)
    with TestClient(app) as client:
        r = client.get("/pages/oldvol")
        assert r.status_code == 200, r.text
        body = r.json()
        assert body["revision"] == 3 and body["flushed_revision"] == 3
        assert body["data_b64"] == base64.b64encode(payload).decode()

        # Upgrade path through the unchanged PUT/flush API.
        patched = bytearray(payload)
        patched[8:24] = b"Q" * 16
        r = client.put(
            "/pages/oldvol",
            json={"data_b64": base64.b64encode(bytes(patched)).decode()},
        )
        assert r.status_code == 200 and r.json()["revision"] == 4
        r = client.post("/pages/oldvol/flush")
        assert r.status_code == 200 and r.json()["newly_flushed_revision"] == 4
        r = client.get("/pages/oldvol/disk")
        assert r.status_code == 200 and r.json()["aux_file_size"] > 0


# ------------------------------------------------------------- fault retry
def test_injected_failure_before_any_delta_keeps_old_version_and_allows_retry(tmp_path):
    page_size = 4096
    pool, faults, storage = _make_stack(tmp_path, page_size=page_size)
    original = _random_page(page_size, seed=3)
    pool.write_page("p", original)
    pool.flush_page("p")
    base_file = tmp_path / "data" / "p.page"
    base_before = base_file.read_bytes()

    pool.reset_write_accounting()
    patched = bytearray(original)
    patched[PATCH_OFFSET : PATCH_OFFSET + PATCH_LEN] = b"\xaa" * 16
    pool.write_page("p", bytes(patched))
    faults.configure(fail=True)
    with pytest.raises(DiskWriteError):
        pool.flush_page("p")

    # The pending revision stays in the cache for retry...
    view = pool.read_page("p")
    assert view["revision"] == 2 and view["flushed_revision"] == 1 and view["dirty"]
    assert view["data"][PATCH_OFFSET : PATCH_OFFSET + 16] == b"\xaa" * 16
    # ...the volume still holds the pre-flush durable version...
    assert base_file.read_bytes() == base_before
    assert storage.read("p").revision == 1
    assert storage.read("p").data == original
    # ...and the failed attempt performed no storage writes at all.
    assert storage.accounting.snapshot()["total_bytes"] == 0
    assert not (tmp_path / "data" / "p.dlog").exists()

    # Clear the existing fault switch and retry the SAME pending revision.
    faults.configure(fail=False)
    result = pool.flush_page("p")
    assert result["newly_flushed_revision"] == 2
    assert storage.read("p").data == bytes(patched)

    restarted = PageStorage(str(tmp_path / "data"), page_size, FaultController()).read("p")
    assert restarted.revision == 2 and restarted.data == bytes(patched)


def test_failure_after_deltas_existing_journal_keeps_last_acked(tmp_path):
    page_size = 256
    pool, faults, storage = _make_stack(tmp_path, page_size=page_size)
    buf = bytearray(_random_page(page_size, seed=5))
    pool.write_page("p", bytes(buf))
    pool.flush_page("p")  # rev 1 base

    for rev in (2, 3):
        buf[16:32] = bytes([rev]) * 16
        pool.write_page("p", bytes(buf))
        assert pool.flush_page("p")["newly_flushed_revision"] == rev

    journal = tmp_path / "data" / "p.dlog"
    journal_size_before = journal.stat().st_size
    last_acked = bytes(buf)

    # Rev 4 fails on the existing fault switch after two journal entries.
    buf[16:32] = b"\x7f" * 16
    pool.write_page("p", bytes(buf))
    faults.configure(fail=True)
    with pytest.raises(DiskWriteError):
        pool.flush_page("p")
    faults.configure(fail=False)

    # Journal untouched, reconstructed disk state is still revision 3.
    assert journal.stat().st_size == journal_size_before
    durable = storage.read("p")
    assert durable.revision == 3 and durable.data == last_acked

    # Retry persists the preserved pending revision.
    assert pool.flush_page("p")["newly_flushed_revision"] == 4
    assert storage.read("p").data == bytes(buf)


# ------------------------------------------------------------- crash recovery
def test_torn_journal_tail_is_ignored_and_repaired_on_next_flush(tmp_path):
    page_size = 256
    data_dir = tmp_path / "data"
    storage = PageStorage(str(data_dir), page_size, FaultController())
    v1 = _random_page(page_size, seed=11)
    storage.write("p", 1, v1)

    v2 = bytearray(v1)
    v2[80:96] = b"2" * 16
    storage.write("p", 2, bytes(v2))  # last acknowledged revision

    # Simulate SIGKILL mid-append of the rev-3 entry: only a prefix lands.
    v3_entry = encode_entry(3, [(80, b"3" * 16)])
    with open(data_dir / "p.dlog", "ab") as fh:
        fh.write(v3_entry[:11])
        fh.flush()
        os.fsync(fh.fileno())

    # "Restart": a brand-new storage instance reads only the complete prefix.
    restarted = PageStorage(str(data_dir), page_size, FaultController())
    recovered = restarted.read("p")
    assert recovered.revision == 2
    assert recovered.data == bytes(v2)

    # The next flush truncates the torn tail and appends the real rev 3.
    pool = BufferPool(restarted, FaultController(), 2)
    view = pool.read_page("p")
    assert view["revision"] == 2 and view["flushed_revision"] == 2
    v3 = bytearray(v2)
    v3[80:96] = b"3" * 16
    pool.write_page("p", bytes(v3))
    assert pool.flush_page("p")["newly_flushed_revision"] == 3
    assert restarted.read("p").data == bytes(v3)


def test_crc_corrupt_tail_entry_is_discarded(tmp_path):
    page_size = 128
    data_dir = tmp_path / "data"
    storage = PageStorage(str(data_dir), page_size, FaultController())
    v1 = _random_page(page_size, seed=12)
    storage.write("q", 1, v1)
    v2 = bytearray(v1)
    v2[0:16] = b"a" * 16
    storage.write("q", 2, bytes(v2))

    # A fully framed but corrupted trailing entry (bad CRC after bit flip).
    bad = bytearray(encode_entry(3, [(0, b"b" * 16)]))
    bad[-1] ^= 0xFF
    with open(data_dir / "q.dlog", "ab") as fh:
        fh.write(bytes(bad))

    recovered = PageStorage(str(data_dir), page_size, FaultController()).read("q")
    assert recovered.revision == 2 and recovered.data == bytes(v2)


def test_crash_between_checkpoint_rename_and_log_reset_converges(tmp_path):
    """Crash window: new BP01 base renamed, old journal not yet truncated."""
    page_size = 256
    data_dir = tmp_path / "data"
    storage = PageStorage(str(data_dir), page_size, FaultController())

    rev1 = _random_page(page_size, seed=13)
    storage.write("c", 1, rev1)

    rev2 = bytearray(rev1)
    rev2[10:26] = b"2" * 16
    storage.write("c", 2, bytes(rev2))

    rev3 = bytearray(rev2)
    rev3[10:26] = b"3" * 16
    # Append the rev-3 delta exactly like the real write path would...
    _entries, valid_end = storage._parse_dlog(str(data_dir / "c.dlog"))
    storage._append_entry(
        str(data_dir / "c.dlog"), encode_entry(3, [(10, bytes(rev3[10:26]))]),
        valid_end,
    )
    # ...then the checkpoint atomically replaces the base with rev 3 and the
    # process is killed before the journal reset.
    storage._write_full_base(str(data_dir / "c.page"), 3, bytes(rev3))

    recovered = PageStorage(str(data_dir), page_size, FaultController()).read("c")
    assert recovered.revision == 3
    assert recovered.data == bytes(rev3)  # complete new version


def test_crash_during_checkpoint_temp_write_leaves_old_base(tmp_path):
    page_size = 256
    data_dir = tmp_path / "data"
    storage = PageStorage(str(data_dir), page_size, FaultController())
    rev1 = _random_page(page_size, seed=14)
    storage.write("t", 1, rev1)
    rev2 = bytearray(rev1)
    rev2[0:16] = b"k" * 16
    storage.write("t", 2, bytes(rev2))

    # Leftover partial temp file from a killed checkpoint write.
    with open(data_dir / "t.page.999.tmp", "wb") as fh:
        fh.write(HEADER.pack(MAGIC, 99, page_size) + b"partial")

    # Opening a new storage (process restart) sweeps stale temps.
    restarted = PageStorage(str(data_dir), page_size, FaultController())
    assert not (data_dir / "t.page.999.tmp").exists()
    recovered = restarted.read("t")
    assert recovered.revision == 2 and recovered.data == bytes(rev2)


# ------------------------------------------------------------- eviction path
def test_dirty_eviction_writeback_uses_delta_journal(tmp_path):
    page_size = 256
    pool, _, storage = _make_stack(tmp_path, page_size=page_size, max_cached=2)
    a = bytearray(_random_page(page_size, seed=15))
    b = _random_page(page_size, seed=16)
    pool.write_page("a", bytes(a))
    pool.write_page("b", b)
    pool.flush_page("a")
    pool.flush_page("b")  # order [a, b]

    # Patch a and make it the LRU victim again.
    a[32:48] = b"e" * 16
    pool.write_page("a", bytes(a))  # touches a -> [b, a]
    pool.read_page("b")             # touch b -> [a, b]

    acc_before = storage.accounting.snapshot()
    # Cache full: evicting dirty LRU 'a' must flush via the delta path.
    result = pool.write_page("c", b"c" * page_size)
    assert result["revision"] == 1
    assert "a" not in pool.stats()["cached_page_ids"]

    acc_after = storage.accounting.snapshot()
    assert acc_after["delta_entries"] > acc_before["delta_entries"]
    assert (tmp_path / "data" / "a.dlog").exists()
    durable = storage.read("a")
    assert durable.revision == 2 and durable.data == bytes(a)

    # Reload after eviction serves the delta-reconstructed version.
    view = pool.read_page("a")
    assert view["revision"] == 2 and view["flushed_revision"] == 2
    assert view["data"] == bytes(a)


# ------------------------------------------------------------- API accounting
def test_delta_endpoints_and_accounting_over_http(tmp_path):
    settings = Settings(
        page_size=128,
        max_cached_pages=2,
        data_dir=str(tmp_path / "data"),
        write_delay_seconds=0.0,
        write_fail=False,
    )
    app = create_app(settings)
    import base64

    with TestClient(app) as client:
        rng = random.Random(4242)
        buf = bytearray(rng.randbytes(128))
        r = client.put(
            "/pages/d", json={"data_b64": base64.b64encode(bytes(buf)).decode()}
        )
        assert r.status_code == 200
        assert client.post("/pages/d/flush").json()["newly_flushed_revision"] == 1

        r = client.post("/admin/write-accounting/reset")
        assert r.json()["total_bytes"] == 0

        n = 24
        for i in range(n):
            buf[16:32] = rng.randbytes(16)
            r = client.put(
                "/pages/d",
                json={"data_b64": base64.b64encode(bytes(buf)).decode()},
            )
            assert r.status_code == 200
            r = client.post("/pages/d/flush")
            assert r.status_code == 200 and r.json()["newly_flushed_revision"] == i + 2
            disk = client.get("/pages/d/disk").json()
            assert disk["total_related_size"] <= disk["original_full_page_size"] + 128

        acc = client.get("/admin/write-accounting").json()
        assert acc["delta_entries"] == n
        # Even with the small-page compaction checkpoints counted, the total
        # stays below one full-page image per flush.
        assert acc["total_bytes"] < n * (HEADER_SIZE + 128)
        stats = client.get("/stats").json()
        assert stats["write_accounting"]["total_bytes"] == acc["total_bytes"]

        assert client.get("/pages/missing/disk").status_code == 404

        # Failure switch still blocks the delta flush and preserves the page.
        client.post("/admin/faults", json={"fail": True})
        buf[16:32] = b"f" * 16
        client.put(
            "/pages/d", json={"data_b64": base64.b64encode(bytes(buf)).decode()}
        )
        r = client.post("/pages/d/flush")
        assert r.status_code == 507
        body = client.get("/pages/d").json()
        assert body["dirty"] is True
        assert body["flushed_revision"] == n + 1
        client.post("/admin/faults", json={"fail": False})
        r = client.post("/pages/d/flush")
        assert r.status_code == 200
        assert r.json()["newly_flushed_revision"] == n + 2


# ------------------------------------------------- real subprocess SIGKILL
def test_subprocess_sigkill_mid_write_recovers_complete_versions(tmp_path):
    """Kill a real worker process repeatedly while it flushes delta patches."""
    if not CRASH_WORKER.exists():
        pytest.skip("tools/crash_worker.py missing")
    data_dir = tmp_path / "crashdata"
    acks = tmp_path / "acks.log"
    intents = tmp_path / "intents.log"
    data_dir.mkdir()

    def last_ack():
        last = None
        if acks.exists():
            for line in acks.read_text().splitlines():
                try:
                    last = json.loads(line)
                except json.JSONDecodeError:
                    pass  # torn append from the killed process
        return last

    for round_no in range(3):
        proc = subprocess.Popen(
            [
                sys.executable,
                str(CRASH_WORKER),
                "--data-dir",
                str(data_dir),
                "--acks",
                str(acks),
                "--intents",
                str(intents),
                "--round",
                str(round_no),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        time.sleep(0.25 + 0.1 * round_no)
        proc.kill()
        out, err = proc.communicate(timeout=10)
        assert proc.returncode == -9, (out, err)

        # Fresh process (new storage instance) must recover without error.
        recovered = PageStorage(str(data_dir), 4096, FaultController()).read(
            "crashpage"
        )
        ack = last_ack()
        if ack is not None:
            # Revision never goes backwards past the last acknowledged flush.
            assert recovered.revision >= ack["rev"]
            if recovered.revision == ack["rev"]:
                # Exactly the last acknowledged complete version.
                assert recovered.data[1024:1040].hex() == ack["patch"]
        assert len(recovered.data) == 4096

    # A final short worker run completes cleanly on the crashed volume.
    proc = subprocess.run(
        [
            sys.executable,
            str(CRASH_WORKER),
            "--data-dir",
            str(data_dir),
            "--acks",
            str(acks),
            "--intents",
            str(intents),
            "--count",
            "5",
        ],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    final = json.loads(proc.stdout.strip().splitlines()[-1])
    recovered = PageStorage(str(data_dir), 4096, FaultController()).read("crashpage")
    assert recovered.revision == final["rev"]
    assert recovered.data[1024:1040].hex() == final["patch"]
