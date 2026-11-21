"""Zero blocks and free slots must not occupy block-sized storage."""

from __future__ import annotations

import hashlib

from conftest import make_base, make_volume, read_block


def stats(client):
    return client.get("/stats").json()


def test_zero_only_base_stores_no_bytes(client):
    response = client.post(
        "/bases", json={"name": "zero-base", "block_size": 8, "block_count": 4}
    )
    assert response.status_code == 201
    base = response.json()
    # All four zero blocks share one content-addressed payload.
    assert base["distinct_payloads"] == 1

    payloads = stats(client)["payloads"]
    assert payloads["distinct"] == 1
    assert payloads["zero_payloads"] == 1
    assert payloads["logical_bytes"] == 8
    assert payloads["stored_bytes"] == 0

    volume = make_volume(client, "vol", base["id"])
    for index in range(4):
        assert read_block(client, volume["id"], index) == b"\x00" * 8
    assert stats(client)["payloads"]["stored_bytes"] == 0


def test_zeroing_a_block_stores_no_bytes_and_shares_payload(client):
    base = make_base(client, "base-a", [b"AAAAAAAA", b"BBBBBBBB"])
    v1 = make_volume(client, "vol-1", base["id"])
    v2 = make_volume(client, "vol-2", base["id"])

    client.post(f"/volumes/{v1['id']}/blocks/0/zero")
    client.post(f"/volumes/{v2['id']}/blocks/1/zero")

    payloads = stats(client)["payloads"]
    # The two zeroed blocks share the single zero payload, which stores nothing.
    assert payloads["zero_payloads"] == 1
    assert payloads["stored_bytes"] == 2 * 8  # only the two base blocks
    # Distinct payloads: AAAAAAAA, BBBBBBBB and the shared zero block.
    assert payloads["logical_bytes"] == 3 * 8

    assert read_block(client, v1["id"], 0) == b"\x00" * 8
    assert read_block(client, v2["id"], 1) == b"\x00" * 8

    listing = client.get(f"/volumes/{v1['id']}/blocks?include_data=false").json()
    zero_entry = listing["blocks"][0]
    assert zero_entry["origin"] == "zeroed"
    assert zero_entry["sha256"] == hashlib.sha256(b"\x00" * 8).hexdigest()
    assert client.get("/verify").json()["ok"] is True


def test_reclaimed_slots_store_no_bytes(client):
    base = make_base(client, "base-a", [b"AAAAAAAA", b"BBBBBBBB"])
    volume = make_volume(client, "vol", base["id"])
    client.delete(f"/volumes/{volume['id']}")

    client.post(f"/bases/{base['id']}/retirement/prepare")
    commit = client.post(f"/bases/{base['id']}/retirement/commit").json()
    # Reclaim is accounted in logical block bytes.
    assert commit["bytes_reclaimed"] == 16

    current = stats(client)
    assert current["free_slots"]["count"] == 2
    assert current["free_slots"]["logical_bytes"] == 16
    assert current["free_slots"]["stored_bytes"] == 0
    assert current["payloads"]["stored_bytes"] == 0

    events = client.get("/reclaim-events").json()
    assert [event["data_bytes"] for event in events] == [8, 8]


def test_reused_zero_slot_is_shared_and_stores_nothing(client):
    base = make_base(client, "base-a", [b"ABCDEFGH"])
    volume = make_volume(client, "vol", base["id"])
    client.post(f"/volumes/{volume['id']}/blocks/0/zero")
    client.post(f"/volumes/{volume['id']}/blocks/0/zero")
    # A repeated zero reuses the zero payload; it never allocates a new one.
    payloads = stats(client)["payloads"]
    assert payloads["distinct"] == 2  # base data + shared zero payload
    assert payloads["zero_payloads"] == 1
    assert payloads["stored_bytes"] == 8
    assert client.get("/verify").json()["ok"] is True
