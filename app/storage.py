"""On-disk page storage with delta journaling and checkpoint compaction.

Layout per page id (all files live inside the data directory)
--------------------------------------------------------------
* ``<page_id>.page`` -- the *base/checkpoint* full page image. It uses the
  original ``BP01`` header (26 bytes) followed by exactly ``page_size``
  payload bytes, so volumes written by the previous whole-page-only version
  keep working unchanged. A checkpoint simply rewrites this file atomically.
* ``<page_id>.dlog`` -- the *delta journal* (auxiliary file). It is a
  concatenation of self-framed, CRC-protected entries. Each flush diffs the
  new full page against the durable reconstructed image and appends one entry
  containing only the maximal changed byte runs (plus the flushed revision,
  so a flush whose bytes happen to be identical still durably records its
  revision). Entries are appended, flushed and fsync'ed before the flush is
  acknowledged.

Recovery and crash atomicity
----------------------------
* Every journal entry is self-describing (magic, revision, region count,
  body length, CRC32). A process killed while appending leaves at most a
  torn trailing entry; recovery replays the complete valid prefix and ignores
  (and later truncates) the bad tail. The valid prefix contains exactly the
  revisions whose flushes were acknowledged, so a restart can never show a
  revision older than the last successfully confirmed one.
* The base file is replaced atomically via temp file + fsync + ``os.replace``
  (plus directory fsync). A crash therefore leaves either the previous
  complete base or the new complete base -- never a torn page.
* When the journal grows to ``checkpoint_bytes`` (default: one page size) the
  current full image is checkpointed into ``<page_id>.page`` and the journal
  is reset. Replaying old entries over the new base is convergent because
  every region stores absolute offsets together with the post-image bytes.
  After a successful flush the page's files are therefore at most
  ``(header + page_size) + page_size`` bytes -- the original full-page file
  plus one extra page size.

Write accounting
----------------
:class:`WriteAccounting` counts the logical bytes handed to file writes for
the base page file(s) and the auxiliary journal, which lets the API demo and
tests quantify the write reduction versus rewriting the whole page per flush.
"""

from __future__ import annotations

import os
import struct
import threading
import zlib
from dataclasses import dataclass, field

from .faults import DiskWriteError, FaultController

MAGIC = b"BP01"
HEADER = struct.Struct("<4sQI10x")
HEADER_SIZE = HEADER.size  # 26
_TMP_SUFFIX = ".tmp"

# Delta journal entry framing (all little-endian, no alignment padding):
#   0  magic         4s  b"DLG1"
#   4  revision      Q   revision this flush acknowledges
#  12  region_count  I   number of changed runs
#  16  body_len      I   length of the region-record body
#  20  crc32         I   CRC32 over the 20-byte prefix + body
#  24  body          ... concatenated region records:
#                         offset I (4), length I (4), data[length]
DLOG_MAGIC = b"DLG1"
DLOG_HEADER = struct.Struct("<4sQIII")
DLOG_HEADER_SIZE = DLOG_HEADER.size  # 24
DLOG_PREFIX = struct.Struct("<4sQII")  # the 16 bytes covered by the CRC
REGION_HEADER = struct.Struct("<II")
# Defensive upper bound for a journal body: each changed run costs 8 header
# bytes and at least one payload byte, so at most ~9 * page_size bytes can be
# produced for a page. A malformed larger body is treated as a torn tail.
_MAX_BODY_FACTOR = 16


class PageNotFound(FileNotFoundError):
    """Raised when no on-disk file exists for a page id."""


class InvalidPageId(ValueError):
    """Raised when a page id cannot be mapped safely to a file name."""


@dataclass(frozen=True)
class StoredPage:
    page_id: str
    revision: int
    data: bytes


@dataclass
class WriteAccounting:
    """Thread-safe counters of bytes written to page vs auxiliary files."""

    lock: threading.Lock = field(default_factory=threading.Lock)
    page_file_bytes: int = 0
    aux_file_bytes: int = 0
    full_page_writes: int = 0
    delta_entries: int = 0
    checkpoints: int = 0
    write_calls: int = 0

    def record_page(self, nbytes: int) -> None:
        with self.lock:
            self.page_file_bytes += nbytes
            self.full_page_writes += 1

    def record_aux(self, nbytes: int) -> None:
        with self.lock:
            self.aux_file_bytes += nbytes

    def record_entry(self) -> None:
        with self.lock:
            self.delta_entries += 1

    def record_checkpoint(self) -> None:
        with self.lock:
            self.checkpoints += 1

    def record_call(self) -> None:
        with self.lock:
            self.write_calls += 1

    def reset(self) -> None:
        with self.lock:
            self.page_file_bytes = 0
            self.aux_file_bytes = 0
            self.full_page_writes = 0
            self.delta_entries = 0
            self.checkpoints = 0
            self.write_calls = 0

    def snapshot(self) -> dict[str, int]:
        with self.lock:
            return {
                "page_file_bytes": self.page_file_bytes,
                "aux_file_bytes": self.aux_file_bytes,
                "total_bytes": self.page_file_bytes + self.aux_file_bytes,
                "full_page_writes": self.full_page_writes,
                "delta_entries": self.delta_entries,
                "checkpoints": self.checkpoints,
                "write_calls": self.write_calls,
            }


def validate_page_id(page_id: str) -> str:
    if not isinstance(page_id, str) or not page_id:
        raise InvalidPageId("page_id must be a non-empty string")
    if len(page_id) > 128:
        raise InvalidPageId("page_id is too long (max 128 characters)")
    if page_id in {".", ".."} or "/" in page_id or "\\" in page_id or "\x00" in page_id:
        raise InvalidPageId("page_id may not contain path separators")
    if page_id.startswith("."):
        raise InvalidPageId("page_id may not start with '.'")
    return page_id


def diff_runs(old: bytes, new: bytes) -> list[tuple[int, bytes]]:
    """Return maximal contiguous runs where ``old`` and ``new`` differ.

    Each result is ``(offset, new_bytes)`` with absolute page offsets. Runs
    are coalesced so a single changed 16-byte region is one record even when
    every byte differs.
    """
    if len(old) != len(new):
        raise ValueError("diff inputs must have equal length")
    runs: list[tuple[int, bytes]] = []
    i = 0
    n = len(new)
    while i < n:
        if old[i] == new[i]:
            i += 1
            continue
        start = i
        while i < n and old[i] != new[i]:
            i += 1
        runs.append((start, new[start:i]))
    return runs


def encode_entry(revision: int, runs: list[tuple[int, bytes]]) -> bytes:
    """Build one framed, CRC-protected delta journal entry."""
    body = bytearray()
    for offset, chunk in runs:
        body += REGION_HEADER.pack(offset, len(chunk))
        body += chunk
    prefix = DLOG_PREFIX.pack(DLOG_MAGIC, revision, len(runs), len(body))
    crc = zlib.crc32(prefix + bytes(body)) & 0xFFFFFFFF
    return prefix + struct.pack("<I", crc) + bytes(body)


class PageStorage:
    def __init__(
        self,
        data_dir: str,
        page_size: int,
        faults: FaultController,
        checkpoint_bytes: int | None = None,
    ) -> None:
        if page_size <= 0:
            raise ValueError("page_size must be positive")
        self.data_dir = data_dir
        self.page_size = page_size
        # Default compaction threshold: one page of journal records. This is
        # what keeps <page>.page + <page>.dlog within the original full-file
        # size plus one page after every successful flush.
        self.checkpoint_bytes = (
            int(checkpoint_bytes) if checkpoint_bytes is not None else page_size
        )
        if self.checkpoint_bytes < 1:
            raise ValueError("checkpoint_bytes must be positive")
        self._faults = faults
        self.accounting = WriteAccounting()
        os.makedirs(self.data_dir, exist_ok=True)
        # Remove temp files left by a process killed mid-write in a previous
        # run. The storage layer is single-process per data directory, so no
        # live writer can own one of these names.
        self._cleanup_stale_temps()

    # ------------------------------------------------------------- paths
    def _path(self, page_id: str) -> str:
        return os.path.join(self.data_dir, f"{validate_page_id(page_id)}.page")

    def _dlog_path(self, page_id: str) -> str:
        return os.path.join(self.data_dir, f"{validate_page_id(page_id)}.dlog")

    def exists(self, page_id: str) -> bool:
        return os.path.exists(self._path(page_id))

    def _cleanup_stale_temps(self) -> None:
        try:
            names = os.listdir(self.data_dir)
        except OSError:
            return
        for name in names:
            if name.endswith(_TMP_SUFFIX):
                self._cleanup(os.path.join(self.data_dir, name))

    @staticmethod
    def _cleanup(path: str) -> None:
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
        except OSError:
            pass

    @staticmethod
    def _fsync_dir(data_dir: str) -> None:
        # Best-effort directory fsync so a rename/truncate is durable.
        try:
            dir_fd = os.open(data_dir, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except OSError:
            pass

    # ------------------------------------------------------------- reading
    def _read_base(self, page_id: str) -> tuple[int, bytearray]:
        """Read the BP01 base image; returns ``(revision, payload)``."""
        path = self._path(page_id)
        try:
            with open(path, "rb") as fh:
                blob = fh.read()
        except FileNotFoundError as exc:
            raise PageNotFound(page_id) from exc
        if len(blob) < HEADER_SIZE:
            raise ValueError(f"page file {path} is truncated")
        magic, revision, size = HEADER.unpack(blob[:HEADER_SIZE])
        if magic != MAGIC:
            raise ValueError(f"page file {path} has a bad header")
        data = blob[HEADER_SIZE:]
        if len(data) != size:
            raise ValueError(f"page file {path} payload size mismatch")
        return revision, bytearray(data)

    def _parse_dlog(
        self, log_path: str
    ) -> tuple[list[tuple[int, list[tuple[int, bytes]]]], int]:
        """Parse the valid (complete, CRC-ok) prefix of a delta journal.

        Returns ``(entries, valid_end_offset)`` where each entry is
        ``(revision, [(offset, chunk), ...])``. Any truncated or corrupt
        trailing frame stops parsing; ``valid_end_offset`` is the byte offset
        after the last good entry and is used to repair the tail on append.
        """
        entries: list[tuple[int, list[tuple[int, bytes]]]] = []
        if not os.path.exists(log_path):
            return entries, 0
        try:
            with open(log_path, "rb") as fh:
                blob = fh.read()
        except OSError:
            return entries, 0

        pos = 0
        total = len(blob)
        max_body = self.page_size * _MAX_BODY_FACTOR
        while pos + DLOG_HEADER_SIZE <= total:
            magic, revision, region_count, body_len, crc = DLOG_HEADER.unpack_from(
                blob, pos
            )
            if magic != DLOG_MAGIC or region_count > self.page_size or body_len > max_body:
                break
            body_start = pos + DLOG_HEADER_SIZE
            body_end = body_start + body_len
            if body_end > total:
                break  # torn header/body from a killed writer
            prefix = blob[pos : pos + DLOG_PREFIX.size]
            body = blob[body_start:body_end]
            if (zlib.crc32(prefix + body) & 0xFFFFFFFF) != crc:
                break  # torn or corrupted tail
            regions: list[tuple[int, bytes]] = []
            cursor = 0
            well_formed = True
            for _ in range(region_count):
                if cursor + REGION_HEADER.size > body_len:
                    well_formed = False
                    break
                offset, length = REGION_HEADER.unpack_from(body, cursor)
                cursor += REGION_HEADER.size
                if length > self.page_size or offset > self.page_size:
                    well_formed = False
                    break
                end = cursor + length
                if end > body_len or offset + length > self.page_size:
                    well_formed = False
                    break
                regions.append((offset, bytes(body[cursor:end])))
                cursor = end
            if not well_formed or cursor != body_len:
                break
            entries.append((revision, regions))
            pos = body_end
        return entries, pos

    def read(self, page_id: str) -> StoredPage:
        """Return the reconstructed durable version of a page.

        The BP01 base image is replayed with every valid delta entry, so the
        returned revision is the newest revision present in the complete
        on-disk prefix (never below the last acknowledged flush).
        """
        base_revision, data = self._read_base(page_id)
        revision = base_revision
        entries, _ = self._parse_dlog(self._dlog_path(page_id))
        for entry_revision, regions in entries:
            for offset, chunk in regions:
                data[offset : offset + len(chunk)] = chunk
            if entry_revision > revision:
                revision = entry_revision
        return StoredPage(page_id=page_id, revision=revision, data=bytes(data))

    def disk_info(self, page_id: str) -> dict:
        """Sizes/format of all files belonging to one page (for the demo)."""
        validate_page_id(page_id)
        base_path = self._path(page_id)
        if not os.path.exists(base_path):
            raise PageNotFound(page_id)
        log_path = self._dlog_path(page_id)
        base_size = os.path.getsize(base_path)
        aux_size = os.path.getsize(log_path) if os.path.exists(log_path) else 0
        entries, _ = self._parse_dlog(log_path)
        return {
            "page_id": page_id,
            "format": "BP01-base + DLG1-delta-journal",
            "page_file": os.path.basename(base_path),
            "page_file_size": base_size,
            "aux_file": os.path.basename(log_path) if aux_size or os.path.exists(log_path) else None,
            "aux_file_size": aux_size,
            "total_related_size": base_size + aux_size,
            "original_full_page_size": HEADER_SIZE + self.page_size,
            "page_size": self.page_size,
            "checkpoint_bytes": self.checkpoint_bytes,
            "dlog_entries": len(entries),
            "size_bound": HEADER_SIZE + 2 * self.page_size,
        }

    # ------------------------------------------------------------- writing
    def _write_full_base(
        self,
        base_path: str,
        revision: int,
        payload: bytes,
        *,
        temp_tag: str = "",
    ) -> None:
        """Atomically write a complete BP01 page image (initial/checkpoint)."""
        tmp_path = f"{base_path}.{os.getpid()}{temp_tag}{_TMP_SUFFIX}"
        try:
            with open(tmp_path, "wb") as fh:
                header = HEADER.pack(MAGIC, revision, self.page_size)
                fh.write(header)
                fh.write(payload)
                fh.flush()
                os.fsync(fh.fileno())
                self.accounting.record_page(len(header) + len(payload))
            os.replace(tmp_path, base_path)
            self._fsync_dir(self.data_dir)
        except DiskWriteError:
            self._cleanup(tmp_path)
            raise
        except OSError as exc:
            self._cleanup(tmp_path)
            raise DiskWriteError(str(exc)) from exc

    def _append_entry(
        self, log_path: str, entry: bytes, valid_end: int
    ) -> None:
        """Append one framed entry, repairing a torn tail first, then fsync."""
        mode = "r+b" if os.path.exists(log_path) else "w+b"
        with open(log_path, mode) as fh:
            fh.seek(0, os.SEEK_END)
            end = fh.tell()
            if end != valid_end:
                # A crashed writer left a partial trailing frame: drop it so
                # the new entry starts at the last good boundary.
                fh.truncate(valid_end)
                fh.seek(valid_end)
            written = fh.write(entry)
            if written != len(entry):  # pragma: no cover - regular files
                raise OSError(f"short write to {log_path}")
            fh.flush()
            os.fsync(fh.fileno())

    def _reset_journal(self, log_path: str) -> None:
        """Truncate the delta journal to zero (creating it if needed)."""
        mode = "r+b" if os.path.exists(log_path) else "w+b"
        with open(log_path, mode) as fh:
            fh.truncate(0)
            fh.flush()
            os.fsync(fh.fileno())

    def _checkpoint(
        self,
        base_path: str,
        log_path: str,
        revision: int,
        payload: bytes,
    ) -> None:
        """Rewrite the full base image at ``revision`` and reset the journal.

        Crash safety of the rename/truncate sequence is documented on the
        module: the two possible intermediate states both reconstruct to the
        newest complete version.
        """
        try:
            self._write_full_base(
                base_path, revision, payload, temp_tag=".ckpt"
            )
            # Base now contains the full new image. Reset the journal durably.
            self._reset_journal(log_path)
        except DiskWriteError:
            raise
        except OSError as exc:
            raise DiskWriteError(str(exc)) from exc
        self.accounting.record_checkpoint()

    def write(self, page_id: str, revision: int, data: bytes) -> None:
        """Durably persist ``(revision, data)`` using minimal disk writes.

        The fault controller is consulted before any disk mutation, which
        lets tests/demos force slowness or failure: an injected failure leaves
        the previous base and journal exactly as they were, so the flush can
        simply be retried.
        """
        if len(data) > self.page_size:
            raise ValueError(
                f"payload of {len(data)} bytes exceeds page size {self.page_size}"
            )
        payload = data + b"\x00" * (self.page_size - len(data))

        # Fault gate first: injected delay/failure happens before touching any
        # page or auxiliary file.
        self._faults.before_write()
        self.accounting.record_call()

        base_path = self._path(page_id)
        log_path = self._dlog_path(page_id)

        if not os.path.exists(base_path):
            # First durable version of this page: write the whole page once as
            # the BP01 base image (identical to the legacy storage behavior).
            self._write_full_base(base_path, revision, payload)
            # Defensive: a journal can only exist alongside a base in normal
            # operation; never replay an orphan journal over a fresh base.
            self._cleanup(log_path)
            return

        # Reconstruct the currently durable image to diff against it.
        base_revision, durable = self._read_base(page_id)
        entries, valid_end = self._parse_dlog(log_path)
        durable_revision = base_revision
        for entry_revision, regions in entries:
            for offset, chunk in regions:
                durable[offset : offset + len(chunk)] = chunk
            if entry_revision > durable_revision:
                durable_revision = entry_revision

        runs = diff_runs(bytes(durable), payload)
        entry = encode_entry(revision, runs)

        full_image_size = HEADER_SIZE + self.page_size
        if len(entry) >= full_image_size:
            # The encoded patch is no smaller than a whole-page image (this
            # happens when most bytes changed, or for very small pages where
            # framing overhead dominates). Fold the current image into the
            # base and reset the journal instead of appending a fat entry.
            self._checkpoint(base_path, log_path, revision, payload)
            return

        # The delta append is the durable commitment for this flush. It is
        # fsync'ed before write() returns and the pool acknowledges the rev.
        self._append_entry(log_path, entry, valid_end)
        self.accounting.record_aux(len(entry))
        self.accounting.record_entry()

        # Keep the auxiliary file bounded: once the journal reaches one page
        # of records, fold it into a fresh full base and reset the journal.
        try:
            log_size = os.path.getsize(log_path)
        except OSError:
            log_size = len(entry)
        if log_size >= self.checkpoint_bytes:
            self._checkpoint(base_path, log_path, revision, payload)
