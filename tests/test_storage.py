"""End-to-end tests for the block-storage drill.

Run with:  /tmp/venv/bin/python -m pytest -q
"""
import json
import os
import shutil
import time

import pytest

from app.storage import (
    BLOCK_SIZE, CLONE_NAMES, PHASE_COMPLETED, PHASE_FAILED, PHASE_GC_SWEEP,
    PHASE_MATERIALIZING, ZERO_HASH, BlockService, StorageError, block_hash,
)

BLOCK_COUNT = 8


@pytest.fixture(autouse=True)
def _clean_failpoint():
    # Failpoints are process-global env vars; never let one test's setting
    # leak into another test running in the same pytest process.
    os.environ.pop("FAILPOINT", None)
    yield
    os.environ.pop("FAILPOINT", None)


@pytest.fixture()
def svc(tmp_path):
    s = BlockService(tmp_path / "data", BLOCK_COUNT)
    s.initialize()
    yield s
    s.stop_worker()


def wait_phase(s, *phases, timeout=10):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = s.retirement_status()["state"]
        if last in phases:
            return s.retirement_status()
        time.sleep(0.02)
    raise AssertionError(f"timed out waiting for {phases}, last state={last}")


def fill(pattern: bytes) -> bytes:
    return (pattern * (BLOCK_SIZE // len(pattern) + 1))[:BLOCK_SIZE]


# --------------------------------------------------------------- basic behavior
def test_template_seeded_and_clones_read_through_index(svc):
    assert svc.template_index_path.exists()
    assert len(svc.template_index) == BLOCK_COUNT
    for name in CLONE_NAMES:
        r = svc.read_block(name, 0)
        assert r.source == "template"
        assert r.ref == "template:0"
        assert len(r.data) == BLOCK_SIZE
        # identical content has identical hash -> single physical copy
        assert svc.store_dir.joinpath(r.hash).is_file()


def test_overwrite_only_affects_selected_clone(svc):
    payload = fill(b"AAAA")
    svc.overwrite_block("clone-a", 2, payload)

    ra = svc.read_block("clone-a", 2)
    rb = svc.read_block("clone-b", 2)
    assert ra.source == "clone" and ra.data == payload
    assert rb.source == "template"  # clone-b untouched

    # fresh service instance sees the persisted overwrite
    svc2 = BlockService(svc.data_dir, BLOCK_COUNT)
    svc2.initialize()
    assert svc2.read_block("clone-a", 2).data == payload
    assert svc2.read_block("clone-b", 2).source == "template"


def test_discard_reads_zero_and_is_persisted(svc):
    svc.discard_block("clone-b", 3)
    r = svc.read_block("clone-b", 3)
    assert r.source == "zero_discard"
    assert r.data == b"\x00" * BLOCK_SIZE
    assert r.hash == ZERO_HASH
    # clone-a still sees the template for the same block
    assert svc.read_block("clone-a", 3).source == "template"

    svc2 = BlockService(svc.data_dir, BLOCK_COUNT)
    svc2.initialize()
    assert svc2.read_block("clone-b", 3).source == "zero_discard"


def test_overwrite_after_discard_replaces_zero(svc):
    svc.discard_block("clone-a", 1)
    payload = fill(b"BBBB")
    svc.overwrite_block("clone-a", 1, payload)
    assert svc.read_block("clone-a", 1).data == payload


def test_block_validation(svc):
    with pytest.raises(StorageError):
        svc.read_block("clone-a", BLOCK_COUNT)
    with pytest.raises(StorageError):
        svc.read_block("clone-a", -1)
    with pytest.raises(StorageError):
        svc.overwrite_block("clone-a", 0, b"short")
    with pytest.raises(StorageError):
        svc.read_block("nope", 0)


def test_content_addressing_deduplicates_identical_blocks(svc):
    # Period 8 divides 512, so every sector has identical content.
    payload = fill(b"DEDUP-00")
    svc.overwrite_block("clone-a", 0, payload)
    svc.overwrite_block("clone-b", 1, payload)
    # New writes are split into 512-byte sectors; this payload has the same
    # content in every sector, so exactly one 512-byte file backs both blocks.
    sectors = {payload[off:off + 512] for off in range(0, BLOCK_SIZE, 512)}
    assert len(sectors) == 1
    sector_hash = block_hash(next(iter(sectors)))
    assert (svc.store_dir / sector_hash).is_file()
    assert (svc.store_dir / sector_hash).stat().st_size == 512
    snap = svc.snapshot()
    assert snap["store"]["files_on_disk"] >= 1
    # template refs (8) + two clone data refs = 10 logical refs
    assert snap["store"]["logical_block_refs"] == BLOCK_COUNT + 2
    assert snap["store"]["deduplicated_bytes"] >= 0
    assert snap["store"]["deduplicated_bytes"] == (
        (snap["store"]["logical_block_refs"] - snap["store"]["distinct_referenced"]) * BLOCK_SIZE)


def test_identical_blocks_are_byte_deduplicated(svc):
    """Two block numbers, two clones, same content: one payload set on disk."""
    payload = fill(b"SAME")
    svc.overwrite_block("clone-a", 0, payload)
    svc.overwrite_block("clone-b", 5, payload)
    refs = [e for c in svc.clones.values() for e in c.blocks.values()]
    assert len(refs) == 2
    assert refs[0]["sectors"] == refs[1]["sectors"]
    # one physical file per distinct sector content (all eight identical here)
    assert len(set(refs[0]["sectors"])) == 1
    assert (svc.store_dir / refs[0]["sectors"][0]).stat().st_size == 512


def test_shared_template_block_stored_once(svc):
    # Before any change both clones resolve block 0 through the same template
    # hash: exactly one physical file backs all references.
    h = svc.template_index[0]
    assert list(svc.store_dir.glob(h)) and (svc.store_dir / h).is_file()
    refs = sum(1 for _ in [svc.read_block(n, 0) for n in CLONE_NAMES])
    assert refs == 2
    assert len(list(svc.store_dir.glob(h))) == 1  # still a single file


# ------------------------------------------------------------------ retirement
def test_full_retirement_flow(svc):
    # Pre-existing clone changes must survive retirement.
    payload_a = fill(b"CLONE-A")
    payload_b = fill(b"CLONE-B")
    svc.overwrite_block("clone-a", 1, payload_a)
    svc.discard_block("clone-b", 2)
    svc.overwrite_block("clone-b", 4, payload_b)

    template_hashes = set(svc.template_index.values())
    svc.start_retirement()
    st = wait_phase(svc, PHASE_COMPLETED)

    assert st["state"] == PHASE_COMPLETED
    assert not svc.template_index_path.exists()
    assert svc.template_index is None

    # Both clones keep their latest independent content.
    assert svc.read_block("clone-a", 1).data == payload_a
    assert svc.read_block("clone-a", 0).source == "clone"  # materialized copy
    assert svc.read_block("clone-b", 2).source == "zero_discard"
    assert svc.read_block("clone-b", 4).data == payload_b
    assert svc.read_block("clone-b", 0).source == "clone"

    # Every on-disk store file has at least one reference; none unreferenced.
    snap = svc.snapshot()
    assert snap["store"]["unreferenced_files"] == []
    on_disk = {p.name for p in svc.store_dir.iterdir()}
    assert on_disk == svc._referenced_hashes()

    # Template blocks still referenced by clones were kept (single copy each).
    for h in template_hashes:
        assert (svc.store_dir / h).is_file()

    # Clones remain fully writable after retirement.
    new_payload = fill(b"POST-RETIRE")
    svc.overwrite_block("clone-a", 5, new_payload)
    assert svc.read_block("clone-a", 5).data == new_payload
    svc.discard_block("clone-b", 6)
    assert svc.read_block("clone-b", 6).source == "zero_discard"


def test_unreferenced_template_blocks_are_deleted(svc):
    # Both clones overwrite the same template block -> its original store file
    # loses every reference once the index is gone and must be GC'd.
    target = 3
    old_hash = svc.template_index[target]
    svc.overwrite_block("clone-a", target, fill(b"X1"))
    svc.overwrite_block("clone-b", target, fill(b"X2"))

    svc.start_retirement()
    wait_phase(svc, PHASE_COMPLETED)
    assert not (svc.store_dir / old_hash).exists()
    assert svc.snapshot()["store"]["unreferenced_files"] == []


def test_retirement_runs_while_clones_stay_writable(svc):
    svc.start_retirement()
    # Hammer both clones with writes/discards while retirement proceeds.
    for i in range(BLOCK_COUNT):
        svc.overwrite_block("clone-a", i, fill(f"A{i:04d}".encode()))
        if i % 2 == 0:
            svc.discard_block("clone-b", i)
        else:
            svc.overwrite_block("clone-b", i, fill(f"B{i:04d}".encode()))
    wait_phase(svc, PHASE_COMPLETED)

    for i in range(BLOCK_COUNT):
        assert svc.read_block("clone-a", i).data == fill(f"A{i:04d}".encode())
        rb = svc.read_block("clone-b", i)
        if i % 2 == 0:
            assert rb.source == "zero_discard"
        else:
            assert rb.data == fill(f"B{i:04d}".encode())
    assert svc.snapshot()["store"]["unreferenced_files"] == []


def test_retirement_failure_leaves_clones_usable_and_can_retry(tmp_path):
    data_dir = tmp_path / "data"
    os.environ["FAILPOINT"] = "before_gc_delete"
    try:
        svc = BlockService(data_dir, BLOCK_COUNT)
        svc.step_delay = 0.05  # slow worker so the failpoint is reached
        svc.initialize()
        svc.overwrite_block("clone-a", 0, fill(b"OK"))
        # Both clones overwrite block 7: after index removal its original
        # content has zero references, guaranteeing the GC has a file to sweep
        # (and therefore reaches the failpoint).
        svc.overwrite_block("clone-a", 7, fill(b"X1"))
        svc.overwrite_block("clone-b", 7, fill(b"X2"))
        svc.start_retirement()
        st = wait_phase(svc, PHASE_FAILED)
        assert "injected failure" in st["error"]
        # Clones keep working normally after the failure.
        assert svc.read_block("clone-a", 0).data == fill(b"OK")
        svc.overwrite_block("clone-b", 1, fill(b"STILL-WORKS"))
        assert svc.read_block("clone-b", 1).data == fill(b"STILL-WORKS")
        svc.stop_worker()
    finally:
        del os.environ["FAILPOINT"]

    # Retry (simulating an operator re-trigger, failpoint now off): resumes
    # from the persisted GC phase and completes.
    svc2 = BlockService(data_dir, BLOCK_COUNT)
    svc2.initialize()
    assert svc2.retirement_status()["state"] == PHASE_FAILED
    assert not svc2.template_index_path.exists()  # index removal already done
    svc2.start_retirement()
    wait_phase(svc2, PHASE_COMPLETED)
    assert svc2.snapshot()["store"]["unreferenced_files"] == []
    assert svc2.read_block("clone-b", 1).data == fill(b"STILL-WORKS")


def test_restart_resumes_interrupted_retirement(tmp_path):
    data_dir = tmp_path / "data"
    svc = BlockService(data_dir, BLOCK_COUNT)
    svc.step_delay = 0.02  # keep the worker in-flight long enough to interrupt it
    svc.initialize()
    svc.overwrite_block("clone-a", 2, fill(b"PERSISTED"))
    svc.start_retirement()
    # Stop the worker mid-flight at whatever phase it reached.
    deadline = time.time() + 5
    while time.time() < deadline:
        state = svc.retirement_status()["state"]
        if state != PHASE_MATERIALIZING:
            break
        time.sleep(0.01)
    svc.stop_worker()
    mid_state = svc.retirement_status()["state"]
    assert mid_state != PHASE_COMPLETED

    # Simulate process restart: brand-new service over the same data volume,
    # which auto-resumes retirement on initialize().
    svc2 = BlockService(data_dir, BLOCK_COUNT)
    svc2.initialize()
    svc2.resume_retirement_on_startup()
    wait_phase(svc2, PHASE_COMPLETED)
    assert svc2.read_block("clone-a", 2).data == fill(b"PERSISTED")
    assert svc2.snapshot()["store"]["unreferenced_files"] == []


def test_restart_after_completion_is_stable(tmp_path):
    data_dir = tmp_path / "data"
    svc = BlockService(data_dir, BLOCK_COUNT)
    svc.initialize()
    svc.start_retirement()
    wait_phase(svc, PHASE_COMPLETED)
    svc.stop_worker()

    svc2 = BlockService(data_dir, BLOCK_COUNT)
    svc2.initialize()  # no template index on disk: must not reseed
    assert svc2.template_index is None
    assert svc2.retirement_status()["state"] == PHASE_COMPLETED
    # Materialized blocks still read correctly.
    r = svc2.read_block("clone-a", 0)
    assert r.source == "clone" and len(r.data) == BLOCK_SIZE


def test_retirement_state_is_durable_json(tmp_path, svc):
    svc.start_retirement()
    wait_phase(svc, PHASE_COMPLETED)
    doc = json.loads(svc.retirement_path.read_text())
    assert doc["state"] == PHASE_COMPLETED
    assert doc["index_removed"] is True
    assert isinstance(doc["gc_deleted"], list)


def test_gc_never_runs_before_index_removal(svc):
    # While the index exists, referenced template blocks stay in the store.
    svc.overwrite_block("clone-a", 0, fill(b"ZZ"))
    snap = svc.snapshot()
    assert snap["template"]["index_present"] is True
    # template still references the original block-0 file
    assert svc.template_index[0] in {p.name for p in svc.store_dir.iterdir()}


def test_failure_before_index_removal_keeps_index(tmp_path):
    data_dir = tmp_path / "data"
    os.environ["FAILPOINT"] = "before_index_remove"
    try:
        svc = BlockService(data_dir, BLOCK_COUNT)
        svc.step_delay = 0.05
        svc.initialize()
        svc.start_retirement()
        wait_phase(svc, PHASE_FAILED)
        svc.stop_worker()
        assert svc.template_index_path.exists()
    finally:
        del os.environ["FAILPOINT"]

    svc2 = BlockService(data_dir, BLOCK_COUNT)
    svc2.initialize()
    # Materialization already copied every template ref into the clone, so
    # reads resolve inside the clone even though the index file still exists.
    assert svc2.read_block("clone-a", 0).source == "clone"
    assert svc2.template_index_path.exists()
    svc2.start_retirement()
    wait_phase(svc2, PHASE_COMPLETED)
    assert not svc2.template_index_path.exists()


# ------------------------------------------------- sector payload semantics
def _sector(data: bytes, i: int) -> bytes:
    return data[i * 512:(i + 1) * 512]


def _block(*sectors: bytes) -> bytes:
    assert len(sectors) == 8
    return b"".join(sectors)


def _unique_sector(tag: bytes, size: int = 512) -> bytes:
    """A sector-sized payload unlikely to collide with template content."""
    head = b"SECTOR|" + tag + b"|"
    return (head * (size // len(head) + 1))[:size]


def test_sector_dedup_across_clones_and_block_numbers(svc):
    """Two blocks differing by one sector share 7 payloads: +4608 bytes."""
    shared = [_unique_sector(f"shared-{i}".encode()) for i in range(7)]
    only_a = _unique_sector(b"only-a")
    only_b = _unique_sector(b"only-b")
    block_a = _block(*shared, only_a)
    block_b = _block(*shared, only_b)
    assert len(block_a) == BLOCK_SIZE and len(block_b) == BLOCK_SIZE
    assert sum(1 for i in range(8) if _sector(block_a, i) != _sector(block_b, i)) == 1

    before = svc.snapshot()["store"]["total_payload_bytes"]

    r1 = svc.overwrite_block("clone-a", 2, block_a)
    r2 = svc.overwrite_block("clone-b", 6, block_b)

    # 8 distinct sectors for the first block + exactly one new sector for the
    # second: 9 * 512 = 4608 new payload bytes.
    assert r1["payload_delta_bytes"] == 8 * 512
    assert r2["payload_delta_bytes"] == 512
    assert r1["total_payload_bytes"] + 512 == r2["total_payload_bytes"]
    assert r2["total_payload_bytes"] - before == 4608

    # Seven payload files are referenced by both blocks, across clones.
    refs_a = svc.clones["clone-a"].blocks[2]["sectors"]
    refs_b = svc.clones["clone-b"].blocks[6]["sectors"]
    assert refs_a[:7] == refs_b[:7]
    assert refs_a[7] != refs_b[7]
    for h in refs_a[:7]:
        assert (svc.store_dir / h).stat().st_size == 512

    # Full 4 KiB reads and whole-block SHA-256 are unchanged in shape.
    ra = svc.read_block("clone-a", 2)
    rb = svc.read_block("clone-b", 6)
    assert ra.data == block_a and rb.data == block_b
    assert ra.hash == block_hash(block_a)
    assert rb.hash == block_hash(block_b)
    assert len(ra.data) == BLOCK_SIZE


def test_discard_frees_only_last_referenced_sectors(svc):
    shared = [_unique_sector(f"s{i}".encode()) for i in range(7)]
    block_a = _block(*shared, _unique_sector(b"a-only"))
    block_b = _block(*shared, _unique_sector(b"b-only"))
    svc.overwrite_block("clone-a", 0, block_a)
    svc.overwrite_block("clone-b", 4, block_b)
    before = svc.snapshot()["store"]["total_payload_bytes"]

    result = svc.discard_block("clone-a", 0)
    # Only clone-a's one exclusive sector loses its last reference.
    assert result["payload_delta_bytes"] == -512
    assert result["total_payload_bytes"] == before - 512
    assert svc.read_block("clone-a", 0).source == "zero_discard"
    # clone-b's block is untouched and still reads back byte-for-byte.
    rb = svc.read_block("clone-b", 4)
    assert rb.data == block_b and rb.hash == block_hash(block_b)
    assert svc.snapshot()["store"]["total_payload_bytes"] == before - 512


def test_overwrite_failure_keeps_previous_block_content(svc):
    original = _block(*[_unique_sector(f"orig-{i}".encode()) for i in range(8)])
    svc.overwrite_block("clone-a", 1, original)
    total_before = svc.snapshot()["store"]["total_payload_bytes"]
    replacement = _block(*[_unique_sector(f"new-{i}".encode()) for i in range(8)])

    for failpoint in ("sector_write_partial", "map_commit"):
        os.environ["FAILPOINT"] = failpoint
        try:
            with pytest.raises(StorageError):
                svc.overwrite_block("clone-a", 1, replacement)
        finally:
            os.environ.pop("FAILPOINT", None)
        # Previous content still readable, both in memory and on disk.
        r = svc.read_block("clone-a", 1)
        assert r.data == original
        assert svc.snapshot()["store"]["total_payload_bytes"] == total_before
        fresh = BlockService(svc.data_dir, BLOCK_COUNT)
        fresh.initialize()
        assert fresh.read_block("clone-a", 1).data == original


def test_failed_first_write_leaves_template_mapping(svc):
    payload = _block(*[_unique_sector(f"first-{i}".encode()) for i in range(8)])
    template_before = svc.read_block("clone-a", 3)
    os.environ["FAILPOINT"] = "map_commit"
    try:
        with pytest.raises(StorageError):
            svc.overwrite_block("clone-a", 3, payload)
    finally:
        os.environ.pop("FAILPOINT", None)
    after = svc.read_block("clone-a", 3)
    assert after.data == template_before.data
    assert after.source == "template"
    # No stray sector payloads survived the aborted write.
    assert svc.snapshot()["store"]["unreferenced_files"] == []


def test_legacy_whole_block_volume_mixes_with_new_sector_writes(tmp_path):
    """An old volume needs no conversion: legacy entries keep reading while
    new writes use sectors, before and after a restart."""
    data_dir = tmp_path / "data"
    svc = BlockService(data_dir, BLOCK_COUNT)
    svc.initialize()
    svc.stop_worker()

    # Fabricate a legacy clone whose block 2 is a whole-block payload, exactly
    # like metadata written by the previous release (no "layout"/"sectors").
    legacy_data = fill(b"LEGACY-BLOCK-")
    legacy_hash = block_hash(legacy_data)
    (svc.store_dir / legacy_hash).write_bytes(legacy_data)
    clone = svc.clones["clone-a"]
    clone.blocks[2] = {"kind": "data", "hash": legacy_hash}
    clone._persist()

    new_data = _block(*[_unique_sector(f"mixed-{i}".encode()) for i in range(8)])
    svc.overwrite_block("clone-b", 5, new_data)

    r_legacy = svc.read_block("clone-a", 2)
    assert r_legacy.source == "clone"
    assert r_legacy.data == legacy_data
    assert r_legacy.hash == legacy_hash
    assert svc.read_block("clone-b", 5).data == new_data

    # Restart: both layouts load from the same metadata file without conversion.
    svc2 = BlockService(data_dir, BLOCK_COUNT)
    svc2.initialize()
    assert svc2.read_block("clone-a", 2).data == legacy_data
    assert svc2.read_block("clone-b", 5).data == new_data
    assert svc2.clones["clone-a"].blocks[2] == {"kind": "data", "hash": legacy_hash}
    assert svc2.clones["clone-b"].blocks[5]["layout"] == "sector"

    # A legacy block can still be replaced by a sector-addressed block.
    replacement = _block(*[_unique_sector(f"repl-{i}".encode()) for i in range(8)])
    result = svc2.overwrite_block("clone-a", 2, replacement)
    assert result["payload_delta_bytes"] == 8 * 512 - BLOCK_SIZE
    assert svc2.read_block("clone-a", 2).data == replacement
    assert not (svc2.store_dir / legacy_hash).exists()  # last reference gone


def test_payload_total_uses_actual_file_lengths_and_ignores_indexes(svc):
    before = svc.snapshot()["store"]["total_payload_bytes"]
    # The seeded template's 4096-byte payload files are exactly what is counted
    # (template index and clone maps live outside store/).
    on_disk = sum(p.stat().st_size for p in svc.store_dir.iterdir() if p.is_file())
    assert before == on_disk
    assert svc.template_index_path.stat().st_size > 0  # index exists but uncounted

    payload = _block(*[_unique_sector(f"len-{i}".encode()) for i in range(8)])
    result = svc.overwrite_block("clone-a", 0, payload)
    assert result["total_payload_bytes"] == sum(
        p.stat().st_size for p in svc.store_dir.iterdir() if p.is_file())


def test_versions_are_monotonic_across_operations(svc):
    s0 = svc.snapshot()
    assert s0["version"] >= 0
    payload = _block(*[_unique_sector(f"v-{i}".encode()) for i in range(8)])
    r1 = svc.overwrite_block("clone-a", 0, payload)
    r2 = svc.overwrite_block("clone-b", 1, payload)
    r3 = svc.discard_block("clone-a", 0)
    assert r1["version"] < r2["version"] < r3["version"]
    snap = svc.snapshot()
    assert snap["version"] == r3["version"]
    assert snap["volume_total_bytes"] == r3["volume_total_bytes"]
    # The version survives a restart and keeps increasing.
    svc2 = BlockService(svc.data_dir, BLOCK_COUNT)
    svc2.initialize()
    r4 = svc2.discard_block("clone-b", 1)
    assert r4["version"] > r3["version"]


def test_retirement_reports_matching_total_and_version(svc):
    payload = _block(*[_unique_sector(f"ret-{i}".encode()) for i in range(8)])
    svc.overwrite_block("clone-a", 0, payload)
    started = svc.start_retirement()
    assert "version" in started and "volume_total_bytes" in started
    st = wait_phase(svc, PHASE_COMPLETED)
    snap = svc.snapshot()
    assert st["version"] == snap["version"]
    assert st["volume_total_bytes"] == snap["store"]["total_payload_bytes"]
    assert st["total_payload_bytes"] == snap["store"]["total_payload_bytes"]
    assert svc.read_block("clone-a", 0).data == payload


def test_missing_sector_payload_during_write_restores_previous_content(svc, monkeypatch):
    original = _block(*[_unique_sector(f"keep-{i}".encode()) for i in range(8)])
    svc.overwrite_block("clone-a", 4, original)
    replacement = _block(*[_unique_sector(f"lost-{i}".encode()) for i in range(8)])

    real_write = __import__("app.storage", fromlist=["_atomic_write_bytes"])._atomic_write_bytes
    state = {"n": 0}

    def flaky(path, data):
        if len(data) == 512:
            state["n"] += 1
            if state["n"] == 5:
                raise OSError("simulated disk fault")
        return real_write(path, data)

    monkeypatch.setattr("app.storage._atomic_write_bytes", flaky)
    with pytest.raises(OSError):
        svc.overwrite_block("clone-a", 4, replacement)
    monkeypatch.undo()

    assert svc.read_block("clone-a", 4).data == original
    assert svc.snapshot()["store"]["unreferenced_files"] == []
    fresh = BlockService(svc.data_dir, BLOCK_COUNT)
    fresh.initialize()
    assert fresh.read_block("clone-a", 4).data == original
