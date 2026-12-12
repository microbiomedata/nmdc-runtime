"""
Tests targeting user password update endpoints and password/user creation timestamps.
"""

from datetime import datetime, timedelta, timezone

import pytest
import requests
from starlette import status

from nmdc_runtime.api.core.auth import get_password_hash, verify_password
from nmdc_runtime.api.db.mongo import get_mongo_db
from nmdc_runtime.api.models.user import UserInDB
from nmdc_runtime.site.resources import RuntimeApiUserClient


def _as_utc(dt: datetime) -> datetime:
    """Normalize a MongoDB-returned datetime (naive UTC) to timezone-aware UTC."""
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)


@pytest.fixture()
def managed_test_user():
    """Creates a dedicated test user without timestamp fields and cleans it up afterward."""
    mdb = get_mongo_db()
    username = "__test_password_update_user"
    initial_password = "InitialPassword123!"
    mdb.users.delete_one({"username": username})
    mdb.users.insert_one(
        UserInDB(
            username=username,
            email="test_update@example.org",
            full_name="Test Update User",
            hashed_password=get_password_hash(initial_password),
            site_admin=["testsite"],
            disabled=False,
        ).model_dump(exclude_unset=True)
    )

    yield {
        "username": username,
        "password": initial_password,
    }

    mdb.users.delete_one({"username": username})


def test_self_service_password_update_requires_authentication(base_url):
    response = requests.patch(
        f"{base_url}/users/me/password",
        json={"new_password": "NewPassword123!"},
    )
    assert response.status_code == status.HTTP_401_UNAUTHORIZED


def test_self_service_password_update_rejects_site_client(api_site_client):
    with pytest.raises(requests.exceptions.HTTPError) as exc_info:
        api_site_client.request(
            "PATCH",
            "/users/me/password",
            {"current_password": "OldPassword123!", "new_password": "NewPassword123!"},
        )
    assert exc_info.value.response.status_code == status.HTTP_403_FORBIDDEN


def test_self_service_password_update_rejects_site_client_even_with_matching_user_doc(
    api_site_client,
):
    mdb = get_mongo_db()
    site_client_id = api_site_client.client_id
    initial_hashed_password = get_password_hash("UserPassword123!")
    mdb.users.delete_one({"username": site_client_id})
    mdb.users.insert_one(
        UserInDB(
            username=site_client_id,
            hashed_password=initial_hashed_password,
            disabled=False,
        ).model_dump(exclude_unset=True)
    )

    try:
        with pytest.raises(requests.exceptions.HTTPError) as exc_info:
            api_site_client.request(
                "PATCH",
                "/users/me/password",
                {
                    "current_password": "UserPassword123!",
                    "new_password": "NewPassword123!",
                },
            )
        assert exc_info.value.response.status_code == status.HTTP_403_FORBIDDEN

        user_doc: dict = mdb.users.find_one({"username": site_client_id})
        assert user_doc["hashed_password"] == initial_hashed_password
        assert "password_updated_at" not in user_doc
    finally:
        mdb.users.delete_one({"username": site_client_id})


def test_self_service_password_update_rejects_disabled_user(
    base_url, managed_test_user
):
    mdb = get_mongo_db()
    client = RuntimeApiUserClient(base_url=base_url, **managed_test_user)
    client.ensure_token()

    mdb.users.update_one(
        {"username": managed_test_user["username"]},
        {"$set": {"disabled": True}},
    )

    with pytest.raises(requests.exceptions.HTTPError) as exc_info:
        client.request(
            "PATCH",
            "/users/me/password",
            {
                "current_password": managed_test_user["password"],
                "new_password": "NewPassword123!",
            },
        )
    assert exc_info.value.response.status_code == status.HTTP_400_BAD_REQUEST


def test_self_service_password_update_requires_current_password(
    base_url, managed_test_user
):
    """
    Tests that the endpoint rejects a request that does not include the user's
    current password, and it does not change the user's password in that case.
    """
    client = RuntimeApiUserClient(base_url=base_url, **managed_test_user)

    with pytest.raises(requests.exceptions.HTTPError) as exc_info:
        client.request(
            "PATCH",
            "/users/me/password",
            {"new_password": "NewPassword123!"},
        )
    assert exc_info.value.response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    # Confirm that the user's password was not changed.
    mdb = get_mongo_db()
    user: dict = mdb.users.find_one({"username": managed_test_user["username"]})
    assert verify_password(managed_test_user["password"], user["hashed_password"])


def test_self_service_password_update_rejects_incorrect_current_password(
    base_url, managed_test_user
):
    """
    Tests that the endpoint rejects a request that includes an incorrect current
    password, and it does not change the user's password in that case.
    """
    client = RuntimeApiUserClient(base_url=base_url, **managed_test_user)

    with pytest.raises(requests.exceptions.HTTPError) as exc_info:
        client.request(
            "PATCH",
            "/users/me/password",
            {
                "current_password": "NotCurrentPassword",
                "new_password": "NewPassword123!",
            },
        )
    assert exc_info.value.response.status_code == status.HTTP_403_FORBIDDEN

    # Confirm that the user's password was not changed.
    mdb = get_mongo_db()
    user: dict = mdb.users.find_one({"username": managed_test_user["username"]})
    assert verify_password(managed_test_user["password"], user["hashed_password"])


def test_self_service_password_update_rejects_passlib_invalid_current_password(
    base_url, managed_test_user
):
    """
    Tests that the endpoint returns a client error (and leaves the stored password
    unchanged) when `current_password` triggers Passlib's invalid-secret
    exceptions (i.e. `PasswordValueError` or `PasswordSizeError`).
    """
    mdb = get_mongo_db()
    username = managed_test_user["username"]
    user_before: dict = mdb.users.find_one({"username": username})
    client = RuntimeApiUserClient(base_url=base_url, **managed_test_user)

    password_containing_null_byte = "Initial\x00Password"
    password_being_too_long = "a" * 4097
    for invalid_current_password in (
        password_containing_null_byte,
        password_being_too_long,
    ):
        with pytest.raises(requests.exceptions.HTTPError) as exc_info:
            client.request(
                "PATCH",
                "/users/me/password",
                {
                    "current_password": invalid_current_password,
                    "new_password": "NewPassword123!",
                },
            )
        assert exc_info.value.response.status_code == status.HTTP_403_FORBIDDEN

        # Confirm that the current password is the same as the initial password.
        user_after: dict = mdb.users.find_one({"username": username})
        assert user_after["hashed_password"] == user_before["hashed_password"]
        assert "password_updated_at" not in user_after


def test_self_service_password_update_validation_errors(base_url, managed_test_user):
    client = RuntimeApiUserClient(base_url=base_url, **managed_test_user)

    # Password shorter than min_length (8) -> 422.
    with pytest.raises(requests.exceptions.HTTPError) as exc_info:
        client.request(
            "PATCH",
            "/users/me/password",
            {
                "current_password": managed_test_user["password"],
                "new_password": "2short!",
            },
        )
    assert exc_info.value.response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    # Password exceeding 72 UTF-8 bytes (ASCII or multi-byte) -> 422.
    # Note: Here, we're building a tuple containing four invalid passwords. As a reminder,
    #       Unicode characters can take anywhere from 1 to 4 bytes to store.
    for invalid_password in ("a" * 73, "é" * 37, "€" * 25, "🥔" * 19):
        with pytest.raises(requests.exceptions.HTTPError) as exc_info:
            client.request(
                "PATCH",
                "/users/me/password",
                {
                    "current_password": managed_test_user["password"],
                    "new_password": invalid_password,
                },
            )
        assert (
            exc_info.value.response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
        )

    # Password at exact 72 UTF-8 byte boundary (36 two-byte chars) -> 200.
    response = client.request(
        "PATCH",
        "/users/me/password",
        {
            "current_password": managed_test_user["password"],
            "new_password": "é" * 36,
        },
    )
    assert response.status_code == status.HTTP_200_OK

    # Extra fields forbidden -> 422.
    with pytest.raises(requests.exceptions.HTTPError) as exc_info:
        client.request(
            "PATCH",
            "/users/me/password",
            {
                "current_password": managed_test_user["password"],
                "new_password": "NewPassword123!",
                "extra_field": "potato",
            },
        )
    assert exc_info.value.response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT


def test_self_service_password_update_success_and_timestamp(
    base_url, managed_test_user
):
    mdb = get_mongo_db()
    username = managed_test_user["username"]
    password_initial = managed_test_user["password"]

    user_initial: dict = mdb.users.find_one({"username": username})
    assert "password_updated_at" not in user_initial

    client = RuntimeApiUserClient(base_url=base_url, **managed_test_user)
    timestamp_initial = datetime.now(timezone.utc) - timedelta(seconds=1)
    replacement_password = "FirstNewPassword123!"
    response = client.request(
        "PATCH",
        "/users/me/password",
        {
            "current_password": password_initial,
            "new_password": replacement_password,  # different from old one
        },
    )
    timestamp_after_update = datetime.now(timezone.utc) + timedelta(seconds=1)
    assert response.status_code == status.HTTP_200_OK

    user_final: dict = mdb.users.find_one({"username": username})
    assert user_final["email"] == user_initial["email"]
    assert user_final["full_name"] == user_initial["full_name"]
    assert user_final["site_admin"] == user_initial["site_admin"]
    assert verify_password(replacement_password, user_final["hashed_password"])
    assert not verify_password(password_initial, user_final["hashed_password"])

    password_updated_at = user_final["password_updated_at"]
    assert isinstance(password_updated_at, datetime)
    assert timestamp_initial <= _as_utc(password_updated_at) <= timestamp_after_update

    # Confirm that the initial password can no longer be used to obtain a token.
    token_response_using_old_password = requests.post(
        f"{base_url}/token",
        data={
            "grant_type": "password",
            "username": username,
            "password": password_initial,
        },
    )
    assert token_response_using_old_password.status_code == status.HTTP_401_UNAUTHORIZED

    # Confirm that the new password can be used to obtain a token.
    token_response_using_new_password = requests.post(
        f"{base_url}/token",
        data={
            "grant_type": "password",
            "username": username,
            "password": replacement_password,
        },
    )
    assert token_response_using_new_password.status_code == status.HTTP_200_OK


def test_admin_password_update_forbids_unauthenticated_and_non_admin(
    base_url, api_user_client, managed_test_user
):
    response = requests.patch(
        f"{base_url}/admin/users/password",
        json={
            "username": managed_test_user["username"],
            "new_password": "AdminSetPassword123!",
        },
    )
    assert response.status_code == status.HTTP_401_UNAUTHORIZED

    with pytest.raises(requests.exceptions.HTTPError) as exc_info:
        api_user_client.request(
            "PATCH",
            "/admin/users/password",
            {
                "username": managed_test_user["username"],
                "new_password": "AdminSetPassword123!",
            },
        )
    assert exc_info.value.response.status_code == status.HTTP_403_FORBIDDEN


def test_admin_password_update_validation_and_not_found(
    api_admin_user_client, managed_test_user
):
    mdb = get_mongo_db()
    nonexistent_username = "__nonexistent_user_for_password_update"
    mdb.users.delete_one({"username": nonexistent_username})

    with pytest.raises(requests.exceptions.HTTPError) as exc_info:
        api_admin_user_client.request(
            "PATCH",
            "/admin/users/password",
            {
                "username": nonexistent_username,
                "new_password": "AdminSetPassword123!",
            },
        )
    assert exc_info.value.response.status_code == status.HTTP_404_NOT_FOUND
    assert mdb.users.count_documents({"username": nonexistent_username}) == 0

    with pytest.raises(requests.exceptions.HTTPError) as exc_info:
        api_admin_user_client.request(
            "PATCH",
            "/admin/users/password",
            {
                "username": managed_test_user["username"],
                "new_password": "2short!",
            },
        )
    assert exc_info.value.response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    # Note: Here, we're building a tuple containing four invalid passwords. As a reminder,
    #       Unicode characters can take anywhere from 1 to 4 bytes to store.
    for invalid_password in ("a" * 73, "é" * 37, "€" * 25, "🥔" * 19):
        with pytest.raises(requests.exceptions.HTTPError) as exc_info:
            api_admin_user_client.request(
                "PATCH",
                "/admin/users/password",
                {
                    "username": managed_test_user["username"],
                    "new_password": invalid_password,
                },
            )
        assert (
            exc_info.value.response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
        )

    response = api_admin_user_client.request(
        "PATCH",
        "/admin/users/password",
        {
            "username": managed_test_user["username"],
            "new_password": "é" * 36,
        },
    )
    assert response.status_code == status.HTTP_200_OK

    with pytest.raises(requests.exceptions.HTTPError) as exc_info:
        api_admin_user_client.request(
            "PATCH",
            "/admin/users/password",
            {
                "username": managed_test_user["username"],
                "new_password": "AdminSetPassword123!",
                "other_field": "potato",
            },
        )
    assert exc_info.value.response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT


def test_admin_password_update_success_and_timestamp(
    base_url, api_admin_user_client, managed_test_user
):
    mdb = get_mongo_db()
    username = managed_test_user["username"]
    password_initial = managed_test_user["password"]

    user_initial: dict = mdb.users.find_one({"username": username})
    assert "password_updated_at" not in user_initial

    timestamp_initial = datetime.now(timezone.utc) - timedelta(seconds=1)
    replacement_password = "AdminUpdatedPassword123!"
    response = api_admin_user_client.request(
        "PATCH",
        "/admin/users/password",
        {
            "username": username,
            "new_password": replacement_password,
        },
    )
    timestamp_after_update = datetime.now(timezone.utc) + timedelta(seconds=1)
    assert response.status_code == status.HTTP_200_OK

    user_final: dict = mdb.users.find_one({"username": username})
    assert user_final["email"] == user_initial["email"]
    assert user_final["full_name"] == user_initial["full_name"]
    assert user_final["site_admin"] == user_initial["site_admin"]
    assert verify_password(replacement_password, user_final["hashed_password"])
    assert not verify_password(password_initial, user_final["hashed_password"])

    password_updated_at = user_final["password_updated_at"]
    assert isinstance(password_updated_at, datetime)
    assert timestamp_initial <= _as_utc(password_updated_at) <= timestamp_after_update

    # Confirm that the new password can be used to obtain a token.
    token_response_using_new_password = requests.post(
        f"{base_url}/token",
        data={
            "grant_type": "password",
            "username": username,
            "password": replacement_password,
        },
    )
    assert token_response_using_new_password.status_code == status.HTTP_200_OK


def test_create_and_update_user_reject_passwords_exceeding_72_utf8_bytes(
    api_admin_user_client, managed_test_user
):
    mdb = get_mongo_db()
    new_username = "__test_user_72_byte_limit"
    mdb.users.delete_one({"username": new_username})

    try:
        # `POST /users` rejects passwords > 72 UTF-8 bytes with 422 and creates nothing.
        #
        # Note: Here, we're building a tuple containing four invalid passwords. As a reminder,
        #       Unicode characters can take anywhere from 1 to 4 bytes to store.
        #
        for invalid_password in ("a" * 73, "é" * 37, "€" * 25, "🥔" * 19):
            with pytest.raises(requests.exceptions.HTTPError) as exc_info:
                api_admin_user_client.request(
                    "POST",
                    "/users",
                    {"username": new_username, "password": invalid_password},
                )
            assert (
                exc_info.value.response.status_code
                == status.HTTP_422_UNPROCESSABLE_CONTENT
            )
            assert mdb.users.count_documents({"username": new_username}) == 0

        # `POST /users` accepts a password at the exact 72 UTF-8 byte boundary.
        create_response = api_admin_user_client.request(
            "POST",
            "/users",
            {"username": new_username, "password": "é" * 36},
        )
        assert create_response.status_code == status.HTTP_201_CREATED

        # `PUT /users` rejects passwords > 72 UTF-8 bytes and leaves user untouched.
        existing_username = managed_test_user["username"]
        user_before: dict = mdb.users.find_one({"username": existing_username})
        for invalid_password in ("a" * 73, "é" * 37, "€" * 25, "🥔" * 19):
            with pytest.raises(requests.exceptions.HTTPError) as exc_info:
                api_admin_user_client.request(
                    "PUT",
                    "/users",
                    {
                        "username": existing_username,
                        "password": invalid_password,
                    },
                )
            assert (
                exc_info.value.response.status_code
                == status.HTTP_422_UNPROCESSABLE_CONTENT
            )
            user_after: dict = mdb.users.find_one({"username": existing_username})
            assert user_after["hashed_password"] == user_before["hashed_password"]
            assert "password_updated_at" not in user_after

        # `PUT /users` accepts a password at the exact 72 UTF-8 byte boundary.
        update_response = api_admin_user_client.request(
            "PUT",
            "/users",
            {"username": existing_username, "password": "é" * 36},
        )
        assert update_response.status_code == status.HTTP_200_OK
    finally:
        mdb.users.delete_one({"username": new_username})


def test_update_user_endpoint_can_disable_user_without_touching_password(
    base_url, api_admin_user_client, managed_test_user
):
    """
    This test demonstrates that the `PUT /users` endpoint can be used to enable/disable
    a given user without necessarily modifying its password.
    """

    mdb = get_mongo_db()
    username = managed_test_user["username"]
    user_initial: dict = mdb.users.find_one({"username": username})
    assert user_initial["disabled"] is False

    # Submit a request to `PUT /users` that disables the user,
    # but doesn't include the "password" field.
    response = api_admin_user_client.request(
        "PUT",
        "/users",
        {"username": username, "disabled": True},
    )
    assert response.status_code == status.HTTP_200_OK
    assert response.json()["disabled"] is True

    # Confirm that the operation didn't modify the user's password.
    user_disabled: dict = mdb.users.find_one({"username": username})
    assert user_disabled["disabled"] is True
    assert user_disabled["hashed_password"] == user_initial["hashed_password"]
    assert "password_updated_at" not in user_disabled
    assert "password" not in user_disabled

    # Submit a request to `PUT /users` that re-enables the user,
    # and doesn't include the "password" field.
    response = api_admin_user_client.request(
        "PUT",
        "/users",
        {"username": username, "disabled": False},
    )
    assert response.status_code == status.HTTP_200_OK
    user_reenabled: dict = mdb.users.find_one({"username": username})
    assert user_reenabled["disabled"] is False
    assert user_reenabled["hashed_password"] == user_initial["hashed_password"]
    assert "password_updated_at" not in user_reenabled
    assert "password" not in user_reenabled
