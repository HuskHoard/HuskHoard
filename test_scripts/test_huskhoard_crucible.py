"""
==============================================================================
HuskHoard Integration & Stress Test Suite
==============================================================================

DESCRIPTION:
    This test suite verifies the end-to-end functionality of HuskHoard, 
    including:
      - Automatic file stubbing and hole-punching (sparse files).
      - Transparent fanotify recall upon file read access.
      - Edge-case handling (0-byte files, unaligned 256KB LTO tape block boundaries).
      - Bitrot detection and checksum validation using `huskhoard scrub`.
      - StreamGate HTTP range request compliance and error handling (416).
      - Multi-threaded thundering-herd concurrent fanotify recall stability.

PRE-REQUISITES & ENVIRONMENT SETUP:
    1. Configure HuskHoard settings for fast test iteration:
       In your Husk configuration file (e.g., config.toml), set the Janitor 
       thresholds so files are archived almost immediately:
       
           [janitor]
           max_age = "0"       # or 0 days
           interval = "2"      # run every 2 seconds

    2. Ensure test storage paths exist:
       - Hot tier directory (`./hot_tier`)
       - Virtual tape container (`./my_archive.img`)

RUNNING THE TESTS:
    This suite requires the HuskHoard daemon running as a background service 
    to handle fanotify interception and the StreamGate HTTP endpoint.

    Step 1: Open Terminal 1 and start the daemon (with root/capabilities):
        $ sudo ./target/release/huskhoard daemon

    Step 2: In Terminal 2, run this test suite:
        $ pytest test_huskhoard_crucible.py -v
==============================================================================
"""


import os
import time
import socket
import hashlib
import subprocess
import urllib.request
import urllib.error
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

import pytest

# Target the EXACT paths Husk uses in the repository
REPO_ROOT = Path(".").resolve()
HOT_TIER = REPO_ROOT / "hot_tier"
TAPE_IMG = REPO_ROOT / "my_archive.img"
DB_PATH = REPO_ROOT / "husk_catalog.db"

# Dynamically locate binary whether named 'husk' or 'huskhoard' in release or debug
def find_binary() -> Path:
    for candidate in [
        REPO_ROOT / "target" / "release" / "husk",
        REPO_ROOT / "target" / "release" / "huskhoard",
        REPO_ROOT / "target" / "debug" / "husk",
        REPO_ROOT / "target" / "debug" / "huskhoard",
    ]:
        if candidate.exists() and os.access(candidate, os.X_OK):
            return candidate
    return REPO_ROOT / "target" / "release" / "husk"

BINARY_PATH = find_binary()

STREAMGATE_HOST = "127.0.0.1"
STREAMGATE_PORT = 8080
LTO_BLOCK_SIZE = 256 * 1024  # 256KB block alignment


def is_in_catalog(file_path: Path) -> bool:
    """Check if a file has been committed to the Husk catalog SQLite database."""
    if not DB_PATH.exists():
        return False
    try:
        import sqlite3
        with sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True) as conn:
            cur = conn.cursor()
            cur.execute("SELECT 1 FROM catalog WHERE file_path = ? LIMIT 1", (str(file_path.resolve()),))
            return cur.fetchone() is not None
    except Exception:
        return False


def wait_for_stub(file_path: Path, timeout: float = 18.0) -> bool:
    """
    Poll until file is settled (>=5s) and the Janitor stubs it.
    Checks xattr, sparse block count, and catalog DB entry.
    """
    deadline = time.time() + timeout
    while time.time() < deadline:
        if file_path.exists():
            # Check xattr
            try:
                if os.getxattr(file_path, "trusted.husk.status") == b"stubbed":
                    return True
            except (OSError, AttributeError):
                pass

            # Check sparse block punch
            st = file_path.stat()
            if st.st_size > 0 and st.st_blocks <= 16 and is_in_catalog(file_path):
                return True
            if st.st_size == 0 and is_in_catalog(file_path):
                return True
        time.sleep(0.5)
    return False


def is_port_open(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=0.5):
            return True
    except (socket.timeout, ConnectionRefusedError, OSError):
        return False


def run_cmd(cmd: list[str]) -> subprocess.CompletedProcess:
    res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"Command failed: {' '.join(cmd)}\nSTDERR: {res.stderr}")
    return res


@pytest.fixture(scope="session", autouse=True)
def verify_daemon_running():
    """Verify the daemon is alive in Terminal 1 before torturing it."""
    if not is_port_open(STREAMGATE_HOST, STREAMGATE_PORT):
        pytest.fail(
            "\n[!] HuskHoard daemon is NOT running on port 8080.\n"
            "Open Terminal 1 and run:\n"
            "    ./target/release/huskhoard daemon\n"
            "Then run pytest again in this terminal."
        )

    if not HOT_TIER.exists() or not TAPE_IMG.exists():
        pytest.fail(
            f"Missing hot_tier ({HOT_TIER}) or my_archive.img ({TAPE_IMG}). "
            "Ensure you formatted the test environment as described in the README."
        )


# ===========================================================================
# Phase 1: The Naive Baseline (Smoke / Sanity)
# ===========================================================================

class TestPhase1NaiveBaseline:
    """
    Verify the fundamental claim: Writing cold data drops physical allocation 
    to a sparse husk while preserving logical size and transparent recall.
    """

    def test_standard_archive_and_sparse_stubbing(self):
        target_path = HOT_TIER / "smoke_file.tar"
        if target_path.exists():
            target_path.unlink()
        payload = os.urandom(8 * 1024 * 1024)  # 8MB
        target_path.write_bytes(payload)
        expected_digest = hashlib.sha256(payload).hexdigest()

        # Settle threshold is 5s; allow up to 18s for Janitor cycle, tape write, and hole punch
        stubbed = wait_for_stub(target_path, timeout=18.0)
        stat_info = os.stat(target_path)

        assert stubbed, (
            f"Stubbing failed: File has {stat_info.st_blocks} blocks allocated ({stat_info.st_blocks * 512} bytes). "
            f"Janitor did not punch a sparse hole; cold data is still on the hot tier."
        )

        assert stat_info.st_size == 8 * 1024 * 1024, (
            f"Developer corrupted file size: expected 8MB, found {stat_info.st_size} bytes."
        )

        # Trigger kernel fanotify transparent recall
        with open(target_path, "rb") as f:
            recalled_data = f.read()

        assert hashlib.sha256(recalled_data).hexdigest() == expected_digest, (
            "Transparent recall payload corruption: Read payload does not match source bytes."
        )


# ===========================================================================
# Phase 2: The Edge & Boundary Crucible
# ===========================================================================

class TestPhase2EdgeCrucible:
    """
    Test 0-byte edge cases and unaligned LTO tape boundaries.
    """

    def test_zero_byte_empty_file(self):
        empty_file = HOT_TIER / "empty_crucible.tar"
        if empty_file.exists():
            empty_file.unlink()
        empty_file.touch()

        # Wait for file to settle and commit to catalog
        assert wait_for_stub(empty_file, timeout=18.0), "0-byte file was not archived by the Janitor."
        assert empty_file.exists(), "Developer deleted 0-byte file during archive cycle."

        with open(empty_file, "rb") as f:
            content = f.read()
        assert len(content) == 0, "0-byte file returned phantom data on read."

    @pytest.mark.parametrize("offset", [-1, 1, 1024])
    def test_lto_block_alignment_boundaries(self, offset):
        """SCSI tapes require 256KB alignment. Test non-aligned record boundaries."""
        size = LTO_BLOCK_SIZE + offset
        test_file = HOT_TIER / f"boundary_{size}.tar"
        if test_file.exists():
            test_file.unlink()
        payload = os.urandom(size)
        test_file.write_bytes(payload)

        # Wait for file to settle and punch sparse hole
        assert wait_for_stub(test_file, timeout=18.0), f"Boundary test file {test_file.name} failed to stub."

        with open(test_file, "rb") as f:
            recalled = f.read()

        assert len(recalled) == size, (
            f"LTO Block alignment failed: wrote {size} bytes, got {len(recalled)}. "
            f"Padding was either leaked or payload was truncated."
        )
        assert recalled == payload, "Bitstream corruption on unaligned block boundary."


# ===========================================================================
# Phase 3: The State & Mutation Invariants
# ===========================================================================

class TestPhase3StateInvariants:
    """
    Test bit-rot detection. If BLAKE3 checksums work, mutating the tape image 
    must cause 'huskhoard scrub' to report data corruption.
    """

    def test_bitrot_detection_on_scrub(self):
        # Using .tar ensures no_compress_extensions keeps the sentinel string raw in the container
        victim = HOT_TIER / "bitrot_victim.tar"
        if victim.exists():
            victim.unlink()
        unique_pattern = b"CRITICAL_INTEGRITY_SENTINEL_STRING_7788" * 64
        victim.write_bytes(unique_pattern)

        # Wait for file to settle and flush to tape
        assert wait_for_stub(victim, timeout=18.0), "bitrot_victim was not flushed to tape in time."

        # Locate and corrupt bytes in virtual tape container, then restore to keep tape intact
        with open(TAPE_IMG, "r+b") as f:
            container = f.read()
            idx = container.find(b"CRITICAL_INTEGRITY_SENTINEL")
            assert idx != -1, (
                "Sentinel string was not found inside my_archive.img! "
                "The Janitor never persisted the file to the virtual tape volume."
            )
            f.seek(idx)
            original_bytes = f.read(8)
            f.seek(idx)
            f.write(b"XXXXXXXX")
            f.flush()

        try:
            scrub_res = run_cmd([str(BINARY_PATH), "scrub", "--tape-dev", str(TAPE_IMG)])
            output = (scrub_res.stdout + scrub_res.stderr).lower()

            assert "error" in output or "corrupt" in output or "mismatch" in output, (
                f"BLAKE3 validation failure: 'scrub' passed cleanly on corrupted media!\n"
                f"Output: {scrub_res.stdout}"
            )
        finally:
            # Restore original bytes so subsequent tests read valid data
            with open(TAPE_IMG, "r+b") as f:
                f.seek(idx)
                f.write(original_bytes)
                f.flush()


# ===========================================================================
# Phase 4: The Stress, Race, and Malice Gauntlet
# ===========================================================================

class TestPhase4Gauntlet:
    """
    HTTP Range exploitation and multi-threaded fanotify thundering herds.
    """

    def test_streamgate_http_ranges(self):
        specimen = HOT_TIER / "stream_specimen.tar"
        if specimen.exists():
            specimen.unlink()
        data = os.urandom(1024 * 1024)  # 1MB
        specimen.write_bytes(data)

        assert wait_for_stub(specimen, timeout=18.0), "stream_specimen was not stubbed in time."

        url = f"http://{STREAMGATE_HOST}:{STREAMGATE_PORT}/stream/{specimen.name}"

        # 1. Valid range request
        req = urllib.request.Request(url, headers={"Range": "bytes=0-1023"})
        try:
            with urllib.request.urlopen(req) as resp:
                chunk = resp.read()
                assert len(chunk) == 1024, f"Expected 1024 bytes, got {len(chunk)}"
                assert chunk == data[:1024], "StreamGate returned corrupted range slice."
        except urllib.error.HTTPError as err:
            pytest.fail(f"StreamGate rejected valid range request with HTTP {err.code}: {err.reason}")

        # 2. Inverted byte range (Start > End) -> Must return 416, never 500
        bad_req = urllib.request.Request(url, headers={"Range": "bytes=5000-2000"})
        try:
            with urllib.request.urlopen(bad_req):
                pytest.fail("StreamGate accepted an inverted Range (5000-2000).")
        except urllib.error.HTTPError as err:
            assert err.code == 416, (
                f"StreamGate returned HTTP {err.code} instead of 416 on invalid range."
            )

    def test_thundering_herd_recall_race(self):
        herd = HOT_TIER / "thundering_herd.tar"
        if herd.exists():
            herd.unlink()
        data = os.urandom(2 * 1024 * 1024)
        herd.write_bytes(data)

        # Wait until it is actually stubbed
        assert wait_for_stub(herd, timeout=18.0), "thundering_herd was not stubbed in time."

        def hammer(idx):
            with open(herd, "rb") as f:
                return f.read() == data

        with ThreadPoolExecutor(max_workers=16) as pool:
            results = list(pool.map(hammer, range(16)))

        assert all(results), (
            "Thundering herd failure: Concurrent fanotify recalls deadlocked or corrupted data."
        )
