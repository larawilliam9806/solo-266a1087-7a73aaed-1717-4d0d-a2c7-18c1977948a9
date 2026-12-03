#!/usr/bin/env python3
"""API demo for the delta-write buffer pool (write amplification reduction).

Scenario (mirrors the acceptance check):
  * A page filled with *random* content is written once and flushed, so it is
    a real, already-persisted full BP01 page.
  * Then N times the SAME 16 bytes at one fixed offset are replaced with
    fresh random content and the page is flushed through the public API
    (PUT /pages/{id} with data_b64, then POST /pages/{id}/flush).
  * The server counts bytes written to the ``.page`` and ``.dlog`` files
    (GET /admin/write-accounting) and reports per-page file sizes
    (GET /pages/{id}/disk). The cumulative disk write count must be far below
    N whole-page rewrites, and the page's files must never exceed the original
    full-page file plus one page size after a successful flush.
  * Finally the existing fault switch (POST /admin/faults {"fail": true})
    makes a flush fail with HTTP 507; the page stays dirty and the pre-flush
    version remains on disk. Clearing the switch and retrying succeeds.

Only the Python standard library is used, so this runs on the host against
the Docker Compose service with just ``python3 demo_delta.py`` (no pip
install needed). It also works against a locally started uvicorn.

Usage:
    docker compose up --build
    python3 demo_delta.py [--base-url http://localhost:8000]
                          [--iterations 32] [--offset 1024]
"""

from __future__ import annotations

import argparse
import base64
import json
import secrets
import time
import urllib.error
import urllib.request


def call(base_url: str, method: str, path: str, payload: dict | None = None):
    """HTTP JSON call; returns (status_code, parsed_json_or_None, raw_text)."""
    url = f"{base_url.rstrip('/')}{path}"
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw else None), raw
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(raw), raw
        except json.JSONDecodeError:
            return exc.code, None, raw


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--iterations", type=int, default=32)
    parser.add_argument("--offset", type=int, default=None,
                        help="byte offset of the patched 16 bytes "
                             "(default: page_size//4 rounded down to 16)")
    args = parser.parse_args()
    n = args.iterations

    print(f"# Delta-write API demo against {args.base_url}")

    status, health, _ = call(args.base_url, "GET", "/health")
    if status != 200 or not health or health.get("status") != "ok":
        print(f"ERROR: service not reachable/healthy at {args.base_url} "
              f"(status={status}); start it with: docker compose up --build")
        return 2
    print(f"GET /health -> {health}")

    status, stats, _ = call(args.base_url, "GET", "/stats")
    if status != 200:
        print(f"ERROR: GET /stats failed: {status}")
        return 2
    page_size = int(stats["page_size"])
    offset = args.offset if args.offset is not None else (page_size // 4) & ~15
    patch_len = 16
    if offset < 0 or offset + patch_len > page_size:
        print(f"ERROR: offset {offset}+{patch_len} does not fit in page_size "
              f"{page_size}")
        return 2
    print(f"GET /stats -> page_size={page_size}, "
          f"max_cached_pages={stats['max_cached_pages']}, "
          f"patch region = bytes [{offset}:{offset + patch_len}] (same spot "
          f"every iteration)")

    page_id = f"delta-demo-{int(time.time())}"

    # --- Step 0: random-content page already durable as a full page ------
    random_page = secrets.token_bytes(page_size)
    print(f"\n[setup] random {page_size}-byte page, e.g. first 16 bytes: "
          f"{random_page[:16].hex()}")
    status, body, _ = call(args.base_url, "PUT", f"/pages/{page_id}",
                           {"data_b64": b64(random_page)})
    assert status == 200, (status, body)
    print(f"curl -X PUT {args.base_url}/pages/{page_id} "
          f"-H 'Content-Type: application/json' "
          f"-d '{{\"data_b64\": \"<{page_size} random bytes base64>\"}}'")
    print(f"PUT -> revision={body['revision']} (in-memory only)")

    status, flush_body, _ = call(args.base_url, "POST",
                                 f"/pages/{page_id}/flush")
    assert status == 200, (status, flush_body)
    print(f"curl -X POST {args.base_url}/pages/{page_id}/flush")
    print(f"flush -> newly_flushed_revision={flush_body['newly_flushed_revision']}")

    status, disk0, _ = call(args.base_url, "GET", f"/pages/{page_id}/disk")
    assert status == 200, (status, disk0)
    original_full = int(disk0["original_full_page_size"])
    print(f"GET /pages/{page_id}/disk -> "
          f"page_file={disk0['page_file']} size={disk0['page_file_size']} "
          f"(original full page file = header 26 + {page_size} = {original_full})")

    status, acc0, _ = call(args.base_url, "POST",
                           "/admin/write-accounting/reset")
    assert status == 200, (status, acc0)
    print("POST /admin/write-accounting/reset -> counters zeroed "
          "(measurement window starts now)")

    # --- Step 1: N times patch the same 16 bytes and flush -----------------
    buf = bytearray(random_page)
    max_related = 0
    bound_violations = 0
    t0 = time.monotonic()
    for i in range(1, n + 1):
        patch = secrets.token_bytes(patch_len)
        buf[offset : offset + patch_len] = patch
        status, put_body, _ = call(args.base_url, "PUT", f"/pages/{page_id}",
                                   {"data_b64": b64(bytes(buf))})
        assert status == 200, (status, put_body)
        status, fr, _ = call(args.base_url, "POST", f"/pages/{page_id}/flush")
        assert status == 200, (status, fr)
        assert fr["newly_flushed_revision"] == i + 1, fr
        status, disk, _ = call(args.base_url, "GET", f"/pages/{page_id}/disk")
        assert status == 200, (status, disk)
        max_related = max(max_related, int(disk["total_related_size"]))
        if disk["total_related_size"] > original_full + page_size:
            bound_violations += 1
        if i == 1 or i % max(1, n // 8) == 0 or i == n:
            print(f"  iter {i:3d}/{n}: rev={i + 1} patch={patch.hex()} "
                  f"dlog_entries={disk['dlog_entries']} "
                  f"page={disk['page_file_size']}B aux={disk['aux_file_size']}B "
                  f"total={disk['total_related_size']}B")
    elapsed = time.monotonic() - t0

    status, acc, _ = call(args.base_url, "GET", "/admin/write-accounting")
    assert status == 200, (status, acc)
    status, disk_final, _ = call(args.base_url, "GET", f"/pages/{page_id}/disk")
    assert status == 200, (status, disk_final)

    naive_bytes = n * original_full
    total_written = int(acc["total_bytes"])
    ratio = total_written / naive_bytes if naive_bytes else 0.0
    bound_limit = original_full + page_size

    print(f"\n[result] {n} patch-flushes in {elapsed:.2f}s")
    print(f"  bytes written to page file ({disk_final['page_file']}): "
          f"{acc['page_file_bytes']} "
          f"(full-page writes={acc['full_page_writes']}, checkpoints={acc['checkpoints']})")
    print(f"  bytes written to aux file ({disk_final['aux_file']}): "
          f"{acc['aux_file_bytes']} ({acc['delta_entries']} delta entries)")
    print(f"  CUMULATIVE page+aux bytes : {total_written}")
    print(f"  naive N x full page file  : {naive_bytes} "
          f"({n} x {original_full})")
    print(f"  reduction                 : {ratio:.2%} of naive "
          f"({(1 - ratio):.1%} fewer bytes)")
    print(f"  max related file size     : {max_related} <= bound {bound_limit} "
          f"(original full {original_full} + one page {page_size})")
    print(f"  final on-disk revision    : {disk_final['dlog_entries']} journal "
          f"entries; GET /pages/{page_id} reports revision={n + 1}")

    ok_volume = total_written < naive_bytes
    ok_bound = bound_violations == 0 and max_related <= bound_limit
    print(f"\n  CHECK cumulative < per-full-page writes : "
          f"{'PASS' if ok_volume else 'FAIL'}")
    print(f"  CHECK size bound after every flush      : "
          f"{'PASS' if ok_bound else 'FAIL'}")

    # --- Step 2: existing fault switch -> flush failure + retry ------------
    print("\n[fault] enable injected disk failure via the existing switch")
    status, fb, _ = call(args.base_url, "POST", "/admin/faults",
                          {"fail": True})
    print(f"curl -X POST {args.base_url}/admin/faults "
          f"-d '{{\"fail\": true}}' -> {status} {fb}")

    buf[offset : offset + patch_len] = b"\xf0\x0d" * 8
    status, put_body, _ = call(args.base_url, "PUT", f"/pages/{page_id}",
                               {"data_b64": b64(bytes(buf))})
    assert status == 200, (status, put_body)
    status, err_body, _raw = call(args.base_url, "POST",
                                  f"/pages/{page_id}/flush")
    print(f"curl -X POST {args.base_url}/pages/{page_id}/flush "
          f"-> HTTP {status} ({err_body})")
    ok_failure = status == 507

    status, view, _ = call(args.base_url, "GET", f"/pages/{page_id}")
    print(f"GET page after failed flush -> revision={view['revision']} "
          f"flushed_revision={view['flushed_revision']} dirty={view['dirty']}")
    ok_retained = (view["dirty"] is True
                    and view["flushed_revision"] == n + 1
                    and view["revision"] == n + 2)

    status, recovered_faults, _ = call(args.base_url, "POST",
                                        "/admin/faults",
                                        {"fail": False})
    print(f"clear fault -> {status} {recovered_faults}")
    status, retry, _ = call(args.base_url, "POST", f"/pages/{page_id}/flush")
    print(f"retry same pending revision -> HTTP {status} "
          f"newly_flushed_revision={retry.get('newly_flushed_revision') if retry else None}")
    ok_retry = status == 200 and retry is not None and \
        retry["newly_flushed_revision"] == n + 2

    print(f"  CHECK failing flush returns 507         : "
          f"{'PASS' if ok_failure else 'FAIL'}")
    print(f"  CHECK pending revision retained         : "
          f"{'PASS' if ok_retained else 'FAIL'}")
    print(f"  CHECK retry after recovery commits       : "
          f"{'PASS' if ok_retry else 'FAIL'}")

    # --- Step 3: restart recovery hint -------------------------------------
    print("\n[restart] To verify crash/restart recovery against the Compose "
          "volume:")
    print("  docker compose restart bufferpool")
    print(f"  curl -s {args.base_url}/pages/{page_id} | jq "
          f"'.revision, .flushed_revision, .dirty'")
    print(f"  curl -s {args.base_url}/pages/{page_id}/disk | jq .")
    print("  Expected after restart: revision="
          f"{n + 2}, flushed_revision={n + 2}, dirty=false (the retried rev).")

    all_ok = ok_volume and ok_bound and ok_failure and ok_retained and ok_retry
    print(f"\nDEMO RESULT: {'ALL CHECKS PASSED' if all_ok else 'SOME CHECKS FAILED'}")
    return 0 if all_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
