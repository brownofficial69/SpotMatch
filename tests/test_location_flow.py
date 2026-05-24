import asyncio


async def test_location_update_returns_bucket(http_client, registered_user):
    resp = await http_client.post(
        "/api/v1/location",
        json={"latitude": 51.5074, "longitude": -0.1278},
        headers=registered_user["headers"],
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["bucket"]
    assert body["changed"] is True


async def test_location_change_flips_changed_flag(http_client, registered_user):
    # First update — fresh, should be `changed=True`
    r1 = await http_client.post(
        "/api/v1/location",
        json={"latitude": 51.5074, "longitude": -0.1278},
        headers=registered_user["headers"],
    )
    assert r1.json()["changed"] is True
    bucket_a = r1.json()["bucket"]

    # Same coords — should NOT change bucket
    r2 = await http_client.post(
        "/api/v1/location",
        json={"latitude": 51.5074, "longitude": -0.1278},
        headers=registered_user["headers"],
    )
    assert r2.json()["bucket"] == bucket_a
    assert r2.json()["changed"] is False

    # Far away coords — different bucket
    r3 = await http_client.post(
        "/api/v1/location",
        json={"latitude": 40.7128, "longitude": -74.0060},
        headers=registered_user["headers"],
    )
    assert r3.json()["bucket"] != bucket_a
    assert r3.json()["changed"] is True


async def test_null_island_rejected(http_client, registered_user):
    resp = await http_client.post(
        "/api/v1/location",
        json={"latitude": 0.0, "longitude": 0.0},
        headers=registered_user["headers"],
    )
    assert resp.status_code == 422


async def test_rate_limit_fires(http_client, registered_user):
    # capacity=6 — the 7th burst request should 429
    statuses = []
    for _ in range(8):
        r = await http_client.post(
            "/api/v1/location",
            json={"latitude": 51.5074, "longitude": -0.1278},
            headers=registered_user["headers"],
        )
        statuses.append(r.status_code)
    assert 429 in statuses, f"expected a 429 in {statuses}"
