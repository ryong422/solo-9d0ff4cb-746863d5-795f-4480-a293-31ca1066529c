"""Upgrading a version-1 database to the compact (NULL-zero) layout."""

from __future__ import annotations

import hashlib
import sqlite3

import pytest
from fastapi.testclient import TestClient

from app.db import Database
from app.main import create_app

V1_SCHEMA = """
PRAGMA foreign_keys = ON;

CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);

CREATE TABLE bases (
    id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE,
    block_size INTEGER NOT NULL CHECK (block_size > 0),
    block_count INTEGER NOT NULL CHECK (block_count > 0),
    status TEXT NOT NULL CHECK (status IN ('active', 'retiring', 'retired')),
    created_at TEXT NOT NULL, retirement_prepared_at TEXT, retired_at TEXT,
    CHECK ((status = 'retired') = (retired_at IS NOT NULL)),
    CHECK (status <> 'active' OR retirement_prepared_at IS NULL)
);

CREATE TABLE payloads (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    block_size INTEGER NOT NULL CHECK (block_size > 0),
    content_hash TEXT,
    data BLOB NOT NULL,
    refcount INTEGER NOT NULL DEFAULT 0 CHECK (refcount >= 0),
    free INTEGER NOT NULL DEFAULT 0 CHECK (free IN (0, 1)),
    reuse_count INTEGER NOT NULL DEFAULT 0 CHECK (reuse_count >= 0),
    created_at TEXT NOT NULL, freed_at TEXT,
    CHECK (length(data) = block_size),
    CHECK ((free = 1) = (content_hash IS NULL))
);
CREATE UNIQUE INDEX idx_payload_content
    ON payloads(block_size, content_hash) WHERE free = 0;
CREATE INDEX idx_payload_free ON payloads(block_size, free);

CREATE TABLE base_blocks (
    base_id TEXT NOT NULL REFERENCES bases(id) ON DELETE CASCADE,
    block_index INTEGER NOT NULL CHECK (block_index >= 0),
    payload_id INTEGER NOT NULL REFERENCES payloads(id),
    PRIMARY KEY (base_id, block_index)
);

CREATE TABLE volumes (
    id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE,
    base_id TEXT REFERENCES bases(id) ON DELETE SET NULL,
    base_name TEXT NOT NULL,
    block_size INTEGER NOT NULL CHECK (block_size > 0),
    block_count INTEGER NOT NULL CHECK (block_count > 0),
    created_at TEXT NOT NULL
);

CREATE TABLE volume_blocks (
    volume_id TEXT NOT NULL REFERENCES volumes(id) ON DELETE CASCADE,
    block_index INTEGER NOT NULL CHECK (block_index >= 0),
    payload_id INTEGER NOT NULL REFERENCES payloads(id),
    origin TEXT NOT NULL CHECK (origin IN ('base', 'written', 'zeroed')),
    PRIMARY KEY (volume_id, block_index)
);

CREATE TABLE reclaim_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    payload_id INTEGER NOT NULL, block_size INTEGER NOT NULL,
    data_bytes INTEGER NOT NULL, reason TEXT NOT NULL,
    reclaimed_at TEXT NOT NULL, reused_at TEXT
);
CREATE INDEX idx_volumes_base ON volumes(base_id);
CREATE INDEX idx_base_blocks_payload ON base_blocks(payload_id);
CREATE INDEX idx_volume_blocks_payload ON volume_blocks(payload_id);
CREATE INDEX idx_reclaim_events_time ON reclaim_events(reclaimed_at);
"""

NOW = "2026-01-01T00:00:00.000000+00:00"


def _build_v1_db(path) -> dict:
    """A version-1 database with zero blocks, a free zero-filled slot and history."""
    conn = sqlite3.connect(path)
    try:
        conn.executescript(V1_SCHEMA)
        conn.execute("INSERT INTO meta VALUES ('schema_version', '1')")
        conn.execute(
            "INSERT INTO bases VALUES ('b1', 'base', 8, 3, 'active', ?, NULL, NULL)",
            (NOW,),
        )
        zero_hash = hashlib.sha256(b"\x00" * 8).hexdigest()
        conn.execute(
            "INSERT INTO payloads(id, block_size, content_hash, data, refcount, free, "
            "created_at) VALUES (1, 8, ?, ?, 2, 0, ?)",
            (hashlib.sha256(b"AAAAAAAA").hexdigest(), b"AAAAAAAA", NOW),
        )
        conn.execute(
            "INSERT INTO payloads(id, block_size, content_hash, data, refcount, free, "
            "created_at) VALUES (2, 8, ?, ?, 4, 0, ?)",
            (zero_hash, b"\x00" * 8, NOW),
        )
        # A released slot from a deleted volume: still a full zero block on disk.
        conn.execute(
            "INSERT INTO payloads(id, block_size, content_hash, data, refcount, free, "
            "reuse_count, created_at, freed_at) "
            "VALUES (3, 8, NULL, ?, 0, 1, 1, ?, ?)",
            (b"\x00" * 8, NOW, NOW),
        )
        conn.execute(
            "INSERT INTO reclaim_events(payload_id, block_size, data_bytes, reason, "
            "reclaimed_at) VALUES (3, 8, 8, 'volume_delete', ?)",
            (NOW,),
        )
        conn.execute(
            "INSERT INTO volumes VALUES ('v1', 'vol', 'b1', 'base', 8, 3, ?)", (NOW,)
        )
        for index, payload_id in enumerate((1, 2, 2)):
            conn.execute(
                "INSERT INTO base_blocks VALUES ('b1', ?, ?)", (index, payload_id)
            )
            conn.execute(
                "INSERT INTO volume_blocks VALUES ('v1', ?, ?, 'base')",
                (index, payload_id),
            )
        conn.commit()
    finally:
        conn.close()
    return {"base_id": "b1", "volume_id": "v1"}


def test_v1_upgrade_drops_zero_bytes_and_keeps_data(tmp_path):
    db_path = tmp_path / "v1.db"
    ids = _build_v1_db(db_path)

    with TestClient(create_app(str(db_path))) as client:
        # Existing content is still readable, including the inline zero block.
        for index, expected in enumerate((b"AAAAAAAA", b"\x00" * 8, b"\x00" * 8)):
            response = client.get(f"/volumes/{ids['volume_id']}/blocks/{index}")
            assert response.status_code == 200
            import base64

            assert base64.b64decode(response.json()["data_base64"]) == expected

        # The live zero payload and the free slot no longer store bytes.
        conn = sqlite3.connect(db_path)
        try:
            rows = dict(
                (row[0], row[1])
                for row in conn.execute(
                    "SELECT id, data IS NULL FROM payloads ORDER BY id"
                )
            )
            assert rows == {1: 0, 2: 1, 3: 1}
            version = conn.execute(
                "SELECT value FROM meta WHERE key = 'schema_version'"
            ).fetchone()[0]
            assert version == "2"
            history = conn.execute(
                "SELECT payload_id, block_size, data_bytes FROM reclaim_events"
            ).fetchall()
            assert history == [(3, 8, 8)]
        finally:
            conn.close()

        stats = client.get("/stats").json()
        assert stats["payloads"]["logical_bytes"] == 16  # two distinct live blocks
        assert stats["payloads"]["stored_bytes"] == 8    # only AAAAAAAA is stored
        assert stats["free_slots"]["count"] == 1
        assert stats["free_slots"]["stored_bytes"] == 0
        assert client.get("/verify").json()["ok"] is True

        # The upgraded database is writable and reuses the released slot.
        response = client.put(
            f"/volumes/{ids['volume_id']}/blocks/0",
            json={"data_base64": "VjFVUEdSQUQ="},  # "V1UPGRAD" (8 bytes)
        )
        assert response.status_code == 200
        assert client.get("/stats").json()["reclaim"]["slots_reused"] >= 1
        assert client.get("/verify").json()["ok"] is True


def test_v1_upgrade_frees_pages_for_reuse(tmp_path):
    """Large zero-filled free slots leave pages on SQLite's freelist."""
    db_path = tmp_path / "big.db"
    block_size = 8192
    conn = sqlite3.connect(db_path)
    try:
        conn.executescript(V1_SCHEMA)
        conn.execute("INSERT INTO meta VALUES ('schema_version', '1')")
        for index in range(40):
            conn.execute(
                "INSERT INTO payloads(block_size, content_hash, data, refcount, free, "
                "created_at, freed_at) VALUES (?, NULL, ?, 0, 1, ?, ?)",
                (block_size, b"\x00" * block_size, NOW, NOW),
            )
            conn.execute(
                "INSERT INTO reclaim_events(payload_id, block_size, data_bytes, reason, "
                "reclaimed_at) VALUES (last_insert_rowid(), ?, ?, 'volume_delete', ?)",
                (block_size, block_size, NOW),
            )
        conn.commit()
        page_size = conn.execute("PRAGMA page_size").fetchone()[0]
        pages_before = conn.execute("PRAGMA page_count").fetchone()[0]
        freelist_before = conn.execute("PRAGMA freelist_count").fetchone()[0]
    finally:
        conn.close()
    assert pages_before * page_size > 40 * block_size

    database = Database(str(db_path))
    database.initialise()
    database.close_thread_connection()

    conn = sqlite3.connect(db_path)
    try:
        stored = conn.execute(
            "SELECT COUNT(*) FROM payloads WHERE free = 1 AND data IS NOT NULL"
        ).fetchone()[0]
        assert stored == 0
        freelist_after = conn.execute("PRAGMA freelist_count").fetchone()[0]
    finally:
        conn.close()
    # The dropped zero payloads are now pages SQLite can hand out again.
    assert freelist_after > freelist_before


def test_interrupted_upgrade_rolls_back_and_retries(tmp_path, monkeypatch):
    db_path = tmp_path / "interrupted.db"
    ids = _build_v1_db(db_path)
    conn = _open(db_path)
    bytes_before = conn.execute(
        "SELECT COUNT(*) FROM payloads WHERE data IS NOT NULL"
    ).fetchone()[0]
    conn.close()

    original = Database._upgrade_v1_to_v2

    def failing(conn):
        # Perform part of the rebuild, then die mid-transaction.
        conn.execute(
            "CREATE TABLE payloads_v2 (id INTEGER PRIMARY KEY, data BLOB)"
        )
        raise RuntimeError("simulated crash during upgrade")

    monkeypatch.setattr(Database, "_upgrade_v1_to_v2", staticmethod(failing))
    with pytest.raises(RuntimeError, match="simulated crash"):
        Database(str(db_path)).initialise()
    monkeypatch.setattr(Database, "_upgrade_v1_to_v2", original)

    # Rolled back: still version 1, no partial table, no data lost.
    conn = _open(db_path)
    version = conn.execute(
        "SELECT value FROM meta WHERE key = 'schema_version'"
    ).fetchone()[0]
    leftover = conn.execute(
        "SELECT COUNT(*) FROM sqlite_master WHERE name = 'payloads_v2'"
    ).fetchone()[0]
    rows = conn.execute(
        "SELECT COUNT(*) FROM payloads WHERE data IS NOT NULL"
    ).fetchone()[0]
    conn.close()
    assert version == "1"
    assert leftover == 0
    assert rows == bytes_before

    # Restarting completes the upgrade and keeps committed data and history.
    with TestClient(create_app(str(db_path))) as client:
        assert client.get("/stats").json()["payloads"]["stored_bytes"] == 8
        assert len(client.get("/reclaim-events").json()) == 1
        for index, expected in enumerate((b"AAAAAAAA", b"\x00" * 8, b"\x00" * 8)):
            response = client.get(f"/volumes/{ids['volume_id']}/blocks/{index}")
            import base64

            assert base64.b64decode(response.json()["data_base64"]) == expected
        assert client.get("/verify").json()["ok"] is True


def test_sigkill_during_upgrade_then_restart_completes(tmp_path):
    """A killed upgrade is rolled back by WAL; the next start finishes it."""
    import os
    import signal
    import subprocess
    import sys

    db_path = tmp_path / "killed.db"
    ids = _build_v1_db(db_path)
    root = str(__import__("pathlib").Path(__file__).resolve().parents[1])
    script = f"""
import os, signal, sys
sys.path.insert(0, {root!r})
from app.db import Database

original = Database._upgrade_v1_to_v2

def crashing(conn):
    conn.execute("CREATE TABLE payloads_v2 (id INTEGER PRIMARY KEY, data BLOB)")
    conn.execute("DELETE FROM reclaim_events")
    # Commit nothing: SIGKILL leaves the WAL with this transaction pending.
    os.kill(os.getpid(), signal.SIGKILL)

Database._upgrade_v1_to_v2 = staticmethod(crashing)
Database({str(db_path)!r}).initialise()
"""
    result = subprocess.run([sys.executable, "-c", script])
    assert result.returncode == -signal.SIGKILL

    # The interrupted upgrade left version 1 with every committed row intact.
    conn = _open(db_path)
    try:
        assert conn.execute(
            "SELECT value FROM meta WHERE key = 'schema_version'"
        ).fetchone()[0] == "1"
        assert conn.execute("SELECT COUNT(*) FROM reclaim_events").fetchone()[0] == 1
        assert conn.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE name = 'payloads_v2'"
        ).fetchone()[0] == 0
    finally:
        conn.close()

    # Restarting completes the upgrade; data and reclaim history survive.
    with TestClient(create_app(str(db_path))) as client:
        import base64

        stats = client.get("/stats").json()
        assert stats["payloads"]["stored_bytes"] == 8
        assert stats["free_slots"]["stored_bytes"] == 0
        assert len(client.get("/reclaim-events").json()) == 1
        for index, expected in enumerate((b"AAAAAAAA", b"\x00" * 8, b"\x00" * 8)):
            response = client.get(f"/volumes/{ids['volume_id']}/blocks/{index}")
            assert base64.b64decode(response.json()["data_base64"]) == expected
        assert client.get("/verify").json()["ok"] is True


def _open(path) -> sqlite3.Connection:
    return sqlite3.connect(path)
