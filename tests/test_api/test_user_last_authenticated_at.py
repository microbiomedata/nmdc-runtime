"""
Tests targeting the last-authentication timestamp that the Runtime records
whenever a user (or site client) authenticates successfully via `POST /token`.
"""

import time
from datetime import datetime, timezone

import pytest
import requests
from starlette import status

from nmdc_runtime.api.core.auth import get_password_hash
from nmdc_runtime.api.core.util import generate_secret
from nmdc_runtime.api.db.mongo import get_mongo_db
from nmdc_runtime.api.models.site import SiteClientInDB, SiteInDB
from nmdc_runtime.api.models.user import UserInDB


def _as_utc(dt: datetime) -> datetime:
    """Normalize a MongoDB-returned datetime (naive UTC) to timezone-aware UTC."""
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)


def _login_as_user(base_url: str, username: str, password: str):
    """Attempts to log in as the specified user, returning the HTTP response."""
    return requests.post(
        f"{base_url}/token",
        data={
            "grant_type": "password",
            "username": username,
            "password": password,
        },
    )


def _login_as_site_client(base_url: str, client_id: str, client_secret: str):
    """Attempts to log in as the specified site client, returning the HTTP response."""
    return requests.post(
        f"{base_url}/token",
        data={
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
        },
    )


@pytest.fixture()
def managed_test_user():
    """Creates a dedicated test user and cleans it up afterward."""
    mdb = get_mongo_db()
    username = "__test_last_authenticated_user"
    password = "SomePassword123!"
    mdb.users.delete_one({"username": username})
    mdb.users.insert_one(
        UserInDB(
            username=username,
            email="test_last_authenticated@example.org",
            full_name="Test Last-Authenticated User",
            hashed_password=get_password_hash(password),
            disabled=False,
        ).model_dump(exclude_unset=True)
    )

    yield {
        "username": username,
        "password": password,
    }

    mdb.users.delete_one({"username": username})


@pytest.fixture()
def managed_test_site_client():
    """Creates a dedicated site with one client, and cleans up afterward."""
    mdb = get_mongo_db()
    site_id = "__test_last_authenticated_site"
    client_id = f"{site_id}-client"
    client_secret = generate_secret()
    mdb.sites.delete_one({"id": site_id})
    mdb.sites.insert_one(
        SiteInDB(
            id=site_id,
            clients=[
                SiteClientInDB(
                    id=client_id,
                    hashed_secret=get_password_hash(client_secret),
                )
            ],
        ).model_dump(exclude_unset=True)
    )

    yield {
        "site_id": site_id,
        "client_id": client_id,
        "client_secret": client_secret,
    }

    mdb.sites.delete_one({"id": site_id})


def test_successful_login_records_last_authenticated_at(base_url, managed_test_user):
    mdb = get_mongo_db()
    username = managed_test_user["username"]

    timestamp_before = datetime.now(timezone.utc)
    response = _login_as_user(base_url, username, managed_test_user["password"])
    timestamp_after = datetime.now(timezone.utc)

    assert response.status_code == status.HTTP_200_OK
    user: dict = mdb.users.find_one({"username": username})
    assert "last_authenticated_at" in user
    assert timestamp_before <= _as_utc(user["last_authenticated_at"]) <= timestamp_after


def test_subsequent_login_updates_last_authenticated_at(base_url, managed_test_user):
    mdb = get_mongo_db()
    username = managed_test_user["username"]

    _login_as_user(base_url, username, managed_test_user["password"])
    first_login_at = _as_utc(
        mdb.users.find_one({"username": username})["last_authenticated_at"]
    )

    # Give the clock time to advance past the millisecond precision of a BSON datetime.
    time.sleep(0.05)

    _login_as_user(base_url, username, managed_test_user["password"])
    second_login_at = _as_utc(
        mdb.users.find_one({"username": username})["last_authenticated_at"]
    )

    assert second_login_at > first_login_at


def test_failed_login_does_not_record_last_authenticated_at(
    base_url, managed_test_user
):
    mdb = get_mongo_db()
    username = managed_test_user["username"]

    response = _login_as_user(base_url, username, "WrongPassword123!")

    assert response.status_code == status.HTTP_401_UNAUTHORIZED

    # Reminder: This user is a test fixture and it gets deleted and recreated between tests.
    user: dict = mdb.users.find_one({"username": username})
    assert "last_authenticated_at" not in user


def test_successful_site_client_login_records_last_authenticated_at(
    base_url, managed_test_site_client
):
    mdb = get_mongo_db()
    client_id = managed_test_site_client["client_id"]

    timestamp_before = datetime.now(timezone.utc)
    response = _login_as_site_client(
        base_url, client_id, managed_test_site_client["client_secret"]
    )
    timestamp_after = datetime.now(timezone.utc)

    assert response.status_code == status.HTTP_200_OK
    site: dict = mdb.sites.find_one({"clients.id": client_id})
    client = next(c for c in site["clients"] if c["id"] == client_id)
    assert "last_authenticated_at" in client
    assert timestamp_before <= _as_utc(client["last_authenticated_at"]) <= timestamp_after


def test_admin_user_list_includes_last_authenticated_at(
    base_url, api_admin_user_client, managed_test_user
):
    username = managed_test_user["username"]
    _login_as_user(base_url, username, managed_test_user["password"])

    rv = api_admin_user_client.request("GET", "/admin/users")
    assert rv.status_code == status.HTTP_200_OK
    users_in_response = rv.json()
    user = next(u for u in users_in_response if u["username"] == username)
    assert user["last_authenticated_at"] is not None
