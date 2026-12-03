"""Crash-loop worker for the delta-storage recovery verification.

Runs a tight loop of: change the same 16 bytes at a fixed offset to fresh
random content -> ``PageStorage.write`` (delta append + occasional
checkpoint) -> append an ack line. A parent harness SIGKILLs this process at
an arbitrary point to simulate a process exiting mid-write.

Logs (JSON lines):
  --intents  one line per attempted revision, written BEFORE the disk write
  --acks     one line per successfully committed revision, written AFTER the
             storage write returned (and its files were fsync'ed)

The final clean run prints one JSON summary line on stdout.

Usage:
    python tools/crash_worker.py --data-dir DIR --acks a.log \
        --intents i.log [--count N] [--page-size 4096] [--offset 1024]
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.faults import FaultController  # noqa: E402
from app.storage import PageStorage  # noqa: E402

PATCH_LEN = 16


def _append_json_line(path: str, record: dict, *, fsync: bool = True) -> None:
    with open(path, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(record) + "\n")
        fh.flush()
        if fsync:
            os.fsync(fh.fileno())


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", required=True)
    parser.add_argument("--acks", required=True)
    parser.add_argument("--intents", required=True)
    parser.add_argument("--count", type=int, default=100_000)
    parser.add_argument("--page-size", type=int, default=4096)
    parser.add_argument("--offset", type=int, default=1024)
    parser.add_argument("--round", type=int, default=0)
    args = parser.parse_args()

    if args.offset + PATCH_LEN > args.page_size:
        parser.error("patch offset + 16 must fit in the page")

    storage = PageStorage(args.data_dir, args.page_size, FaultController())
    page_id = "crashpage"

    if storage.exists(page_id):
        stored = storage.read(page_id)
        revision = stored.revision
        buf = bytearray(stored.data)
    else:
        revision = 0
        buf = bytearray(secrets.token_bytes(args.page_size))
        revision += 1
        # First durable version: full BP01 base image.
        storage.write(page_id, revision, bytes(buf))
        _append_json_line(
            args.acks,
            {"rev": revision, "patch": buf[args.offset : args.offset + PATCH_LEN].hex()},
        )

    final_rev = revision
    final_patch = None
    for _ in range(args.count):
        patch = secrets.token_bytes(PATCH_LEN)
        buf[args.offset : args.offset + PATCH_LEN] = patch
        revision += 1
        final_rev = revision
        final_patch = patch.hex()

        _append_json_line(
            args.intents, {"rev": revision, "patch": patch.hex(), "round": args.round}
        )
        # This is the commit point: delta append (and possibly checkpoint)
        # is fully durable when write() returns.
        storage.write(page_id, revision, bytes(buf))
        _append_json_line(
            args.acks, {"rev": revision, "patch": patch.hex(), "round": args.round}
        )

    print(json.dumps({"rev": final_rev, "patch": final_patch}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
