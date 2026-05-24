import uuid

import pytest


async def test_register_returns_token(http_client):
    email = f"u-{uuid.uuid4().hex[:8]}@example.com"
    resp = await http_client.post(
        "/api/v1/auth/register",
        json={"email": email, "password": "abcdefgh"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["access_token"]
    assert body["token_type"] == "bearer"
    assert body["user_id"]


async def test_register_duplicate_email_409(http_client, registered_user):
    resp = await http_client.post(
        "/api/v1/auth/register",
        json={
            "email": registered_user["email"],
            "password": "anotherpassword",
        },
    )
    assert resp.status_code == 409


async def test_login_returns_token(http_client, registered_user):
    resp = await http_client.post(
        "/api/v1/auth/login",
        json={
            "email": registered_user["email"],
            "password": registered_user["password"],
        },
    )
    assert resp.status_code == 200
    assert resp.json()["user_id"] == registered_user["user_id"]


async def test_login_bad_password_401(http_client, registered_user):
    resp = await http_client.post(
        "/api/v1/auth/login",
        json={"email": registered_user["email"], "password": "wrongpassword"},
    )
    assert resp.status_code == 401


async def test_protected_route_requires_token(http_client):
    resp = await http_client.post(
        "/api/v1/location",
        json={"latitude": 51.5, "longitude": -0.12},
    )
    assert resp.status_code == 401


async def test_protected_route_works_with_token(http_client, registered_user):
    resp = await http_client.post(
        "/api/v1/location",
        json={"latitude": 51.5, "longitude": -0.12},
        headers=registered_user["headers"],
    )
    assert resp.status_code == 200
    assert "bucket" in resp.json()
