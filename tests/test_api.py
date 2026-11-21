"""HTTP-level tests against the FastAPI app using an in-process ASGI client."""
import os

import pytest
from fastapi.testclient import TestClient


@pytest.fixture()
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("BLOCK_COUNT", "8")
    # Import after env vars are set; reload module so settings pick them up.
    import importlib
    import app.main as main
    importlib.reload(main)
    with TestClient(main.app) as c:
        yield c, main


def test_health_and_status(client):
    c, _ = client
    assert c.get("/healthz").json() == {"ok": True}
    st = c.get("/api/status").json()
    assert st["block_size"] == 4096
    assert st["block_count"] == 8
    assert st["template"]["index_present"] is True
    assert {x["name"] for x in st["clones"]} == {"clone-a", "clone-b"}


def test_read_overwrite_discard_cycle(client):
    c, _ = client
    no = 3
    # initial read goes through template
    r = c.get(f"/api/clones/clone-a/blocks/{no}").json()
    assert r["source"] == "template"

    # overwrite via pattern
    resp = c.put(f"/api/clones/clone-a/blocks/{no}", json={"pattern": "ones"})
    assert resp.status_code == 200
    r = c.get(f"/api/clones/clone-a/blocks/{no}").json()
    assert r["source"] == "clone"
    assert r["data_hex"] == "ff" * 4096

    # clone-b unaffected
    assert c.get(f"/api/clones/clone-b/blocks/{no}").json()["source"] == "template"

    # discard -> zero
    assert c.delete(f"/api/clones/clone-a/blocks/{no}").status_code == 200
    r = c.get(f"/api/clones/clone-a/blocks/{no}").json()
    assert r["source"] == "zero_discard"
    assert r["data_hex"] == "00" * 4096


def test_hex_and_base64_write(client):
    c, _ = client
    data_hex = "ab" * 4096
    r = c.put("/api/clones/clone-b/blocks/0", json={"data_hex": data_hex})
    assert r.status_code == 200
    got = c.get("/api/clones/clone-b/blocks/0").json()
    assert got["data_hex"] == data_hex

    import base64
    payload = bytes(range(256)) * 16
    r = c.put("/api/clones/clone-b/blocks/1",
              json={"data_base64": base64.b64encode(payload).decode()})
    assert r.status_code == 200
    assert c.get("/api/clones/clone-b/blocks/1").json()["data_base64"] == \
        base64.b64encode(payload).decode()


def test_bad_inputs_rejected(client):
    c, _ = client
    assert c.put("/api/clones/clone-a/blocks/0", json={"data_hex": "ab"}).status_code == 400
    assert c.put("/api/clones/clone-a/blocks/0", json={}).status_code == 400
    assert c.get("/api/clones/clone-a/blocks/99").status_code == 400
    assert c.get("/api/clones/ghost/blocks/0").status_code == 400


def test_template_endpoint_then_404_after_retirement(client):
    c, main = client
    assert c.get("/api/template/blocks/0").json()["source"] == "template"
    r = c.post("/api/retirement/start")
    assert r.status_code == 200

    import time
    deadline = time.time() + 10
    while time.time() < deadline:
        st = c.get("/api/retirement").json()
        if st["state"] == "completed":
            break
        time.sleep(0.05)
    assert st["state"] == "completed"
    assert c.get("/api/template/blocks/0").status_code == 404
    snap = c.get("/api/status").json()
    assert snap["store"]["unreferenced_files"] == []
    assert snap["template"]["index_present"] is False


def test_index_page_served(client):
    c, _ = client
    r = c.get("/")
    assert r.status_code == 200
    assert "text/html" in r.headers["content-type"]


def test_write_response_reports_delta_total_and_version(client):
    c, _ = client
    # eight distinct sectors -> eight new 512-byte payload files
    payload = b"".join(bytes([i]) * 512 for i in range(8))
    payload_hex = payload.hex()
    before = c.get("/api/status").json()["store"]["total_payload_bytes"]

    r = c.put("/api/clones/clone-a/blocks/2", json={"data_hex": payload_hex}).json()
    assert r["ok"] is True and r["operation"] == "overwrite"
    assert r["block_no"] == 2 and r["kind"] == "data"
    assert r["payload_delta_bytes"] == 8 * 512
    assert r["volume_total_bytes"] == r["total_payload_bytes"]
    assert r["version"] >= 1
    # total reflects only payload files, not clone maps/indexes
    status = c.get("/api/status").json()
    assert status["store"]["total_payload_bytes"] == before + 4096
    assert status["version"] == r["version"]
    import hashlib
    assert r["hash"] == hashlib.sha256(bytes.fromhex(payload_hex)).hexdigest()

    # A read still returns the full 4 KiB block and the whole-block sha256.
    got = c.get("/api/clones/clone-a/blocks/2").json()
    assert got["length"] == 4096
    assert got["data_hex"] == payload_hex
    assert got["sha256"] == r["hash"]

    d = c.delete("/api/clones/clone-a/blocks/2").json()
    assert d["payload_delta_bytes"] == -4096
    assert d["volume_total_bytes"] == before
    assert d["version"] > r["version"]


def test_retirement_poll_reports_total_and_same_version(client):
    c, _ = client
    c.put("/api/clones/clone-a/blocks/0", json={"pattern": "ones"})
    started = c.post("/api/retirement/start").json()
    assert "version" in started and "volume_total_bytes" in started

    import time
    deadline = time.time() + 10
    while time.time() < deadline:
        st = c.get("/api/retirement").json()
        if st["state"] == "completed":
            break
        time.sleep(0.05)
    status = c.get("/api/status").json()
    assert st["volume_total_bytes"] == status["store"]["total_payload_bytes"]
    assert st["version"] == status["version"]


def test_shared_sector_writes_conserve_payload_bytes(client):
    """Two blocks differing by one sector add exactly 4608 bytes."""
    c, _ = client
    shared = [(b"SHARED|%d|" % i) * 60 for i in range(7)]
    shared = [s[:512].ljust(512, b"x") for s in shared]
    only_a = b"A" * 512
    only_b = b"B" * 512
    block_a = b"".join(shared + [only_a])
    block_b = b"".join(shared + [only_b])
    before = c.get("/api/status").json()["store"]["total_payload_bytes"]

    ra = c.put("/api/clones/clone-a/blocks/5",
               json={"data_hex": block_a.hex()}).json()
    rb = c.put("/api/clones/clone-b/blocks/7",
               json={"data_hex": block_b.hex()}).json()
    after = c.get("/api/status").json()["store"]["total_payload_bytes"]
    assert after - before == 4608
    assert ra["version"] < rb["version"]

    got_a = c.get("/api/clones/clone-a/blocks/5").json()
    got_b = c.get("/api/clones/clone-b/blocks/7").json()
    assert got_a["data_hex"] == block_a.hex()
    assert got_b["data_hex"] == block_b.hex()

    d = c.delete("/api/clones/clone-a/blocks/5").json()
    assert d["payload_delta_bytes"] == -512
    got_b = c.get("/api/clones/clone-b/blocks/7").json()
    assert got_b["data_hex"] == block_b.hex()
    assert (c.get("/api/status").json()["store"]["total_payload_bytes"]
            == after - 512)


def test_ledger_js_served(client):
    c, _ = client
    r = c.get("/static/ledger.js")
    assert r.status_code == 200
    assert "javascript" in r.headers["content-type"]
    assert "recordOperation" in r.text
