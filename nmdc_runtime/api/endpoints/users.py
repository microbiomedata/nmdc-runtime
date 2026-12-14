import logging
from datetime import timedelta
from typing import Annotated

import pymongo.database
import requests
import jwt
from fastapi import Depends, APIRouter, HTTPException, status, Cookie
from jwt.exceptions import PyJWTError
from passlib.exc import PasswordSizeError, PasswordValueError
from starlette.requests import Request
from starlette.responses import RedirectResponse, PlainTextResponse

from nmdc_runtime.api.core.auth import (
    OAuth2PasswordOrClientCredentialsRequestForm,
    Token,
    ACCESS_TOKEN_EXPIRES,
    create_access_token,
    ORCID_JWK,
    ORCID_JWS_VERITY_ALGORITHM,
    credentials_exception,
)
from nmdc_runtime.api.core.auth import get_password_hash, verify_password
from nmdc_runtime.api.core.util import generate_secret, now
from nmdc_runtime.api.db.mongo import get_mongo_db
from nmdc_runtime.api.endpoints.util import BASE_URL_EXTERNAL
from nmdc_runtime.api.models.site import authenticate_site_client
from nmdc_runtime.api.models.user import (
    AdminUserPasswordUpdateIn,
    TimestampedUser,
    UserInDB,
    UserIn,
    UserPasswordUpdateIn,
    UserUpdateIn,
    get_user,
)
from nmdc_runtime.api.models.user import (
    authenticate_user,
    User,
    get_current_active_user,
    get_current_active_user_and_subject_prefix,
)
from nmdc_runtime.config import (
    ORCID_BASE_URL,
    ORCID_NMDC_CLIENT_ID,
    ORCID_NMDC_CLIENT_SECRET,
)

router = APIRouter()

logger = logging.getLogger(__name__)


@router.get("/orcid_code", response_class=RedirectResponse, include_in_schema=False)
async def receive_orcid_code(request: Request, code: str, state: str | None = None):
    rv = requests.post(
        f"{ORCID_BASE_URL}/oauth/token",
        data=(
            f"client_id={ORCID_NMDC_CLIENT_ID}&client_secret={ORCID_NMDC_CLIENT_SECRET}&"
            f"grant_type=authorization_code&code={code}&redirect_uri={BASE_URL_EXTERNAL}/orcid_code"
        ),
        headers={
            "Content-type": "application/x-www-form-urlencoded",
            "Accept": "application/json",
        },
    )
    token_response = rv.json()
    response = RedirectResponse(state or request.url_for("custom_swagger_ui_html"))
    for key in ["user_orcid", "user_name", "user_id_token"]:
        response.set_cookie(
            key=key,
            value=token_response[key.replace("user_", "")],
            max_age=2592000,
        )
    return response


@router.get("/orcid_jwt")
async def get_orcid_jwt(user_id_token: Annotated[str | None, Cookie()] = None):
    if user_id_token:
        return PlainTextResponse(content=user_id_token)
    else:
        return PlainTextResponse(content="No ORCiD cookie found. Did you log in?")


def _record_user_token_issuance(mdb: pymongo.database.Database, username: str) -> None:
    """
    Records the time at which an access token was most recently issued to the
    specified user. Administrators can use this timestamp to audit account usage.
    """
    # Note: We use `$max` instead of `$set` so that we are always writing the latest timestamp we
    #       have. This comes into play when a user has multiple token requests in flight at the
    #       same time, and the one that generated a later timestamp finishes first, and the one
    #       that generated an earlier timestamp finishes second. Unlikely (I think), but possible.
    # Docs: https://oneuptime.com/blog/post/2026-03-31-mongodb-how-to-use-max-to-update-a-field-only-if-the-new-value-is-hi/view#using-max-with-dates
    result = mdb.users.update_one(
        {"username": username},
        {"$max": {"token_issued_at": now()}},
    )
    if result.matched_count == 0:
        logger.warning(
            f"Unable to record token issuance for user '{username}': user not found."
        )


def _record_site_client_token_issuance(
    mdb: pymongo.database.Database, client_id: str
) -> None:
    """
    Records the time at which an access token was most recently issued to the
    specified site client.
    """
    result = mdb.sites.update_one(
        {"clients.id": client_id},
        {"$max": {"clients.$.token_issued_at": now()}},
    )
    if result.matched_count == 0:
        logger.warning(
            f"Unable to record token issuance for site client '{client_id}':"
            " client not found."
        )


@router.post("/token", response_model=Token)
async def login_for_access_token(
    form_data: OAuth2PasswordOrClientCredentialsRequestForm = Depends(),
    mdb: pymongo.database.Database = Depends(get_mongo_db),
):
    if form_data.grant_type == "password":
        user = authenticate_user(mdb, form_data.username, form_data.password)
        if not user:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Incorrect username or password",
                headers={"WWW-Authenticate": "Bearer"},
            )
        _record_user_token_issuance(mdb, user.username)
        access_token_expires = timedelta(**ACCESS_TOKEN_EXPIRES.model_dump())
        access_token = create_access_token(
            data={"sub": f"user:{user.username}"}, expires_delta=access_token_expires
        )
    else:  # form_data.grant_type == "client_credentials"
        # If the HTTP request didn't include a Client Secret, we validate the Client ID as an ORCID JWT.
        # We get a username from that ORCID JWT and fetch the corresponding user record from our database,
        # creating that user record if it doesn't already exist.
        if not form_data.client_secret:
            try:
                # Decode a JWT that was generated by ORCID's servers.
                payload = jwt.decode(
                    form_data.client_id,
                    key=jwt.PyJWK.from_dict(ORCID_JWK),
                    algorithms=[ORCID_JWS_VERITY_ALGORITHM],
                    audience=ORCID_NMDC_CLIENT_ID,
                    issuer=ORCID_BASE_URL,
                    # Note: We allow for some clock skew just in case the clock used by ORCID's
                    #       server was slightly offset from the clock used by this one.
                    leeway=timedelta(seconds=30),
                    options={
                        "require": [
                            # Require "iss" so we can confirm the token was issued by ORCID.
                            "iss",
                            # Require "sub" so we can extract the user's ORCID ID from it.
                            "sub",
                        ],
                        # Refrain from verifying "exp" because whoever implemented ORCID Login in
                        # this codebase chose to store the ORCID-generated JWT in a cookie for 30 days;
                        # whereas, the "exp" value set by ORCID is much shorter. So, this is here to
                        # prevent the decoding function from rejecting those tokens before whoever
                        # implemented ORCID Login in this codebase would have expected.
                        "verify_exp": False,
                    },
                )
                subject: str = payload["sub"]
                user = get_user(mdb, subject)

                # If we didn't find an existing user having the username we extracted from the
                # token, we automatically create such a user now.
                if user is None:
                    created_at = now()
                    mdb.users.insert_one(
                        UserInDB(
                            username=subject,
                            hashed_password=get_password_hash(generate_secret()),
                            user_created_at=created_at,
                            password_updated_at=created_at,
                        ).model_dump(exclude_unset=True)
                    )
                    user = get_user(mdb, subject)
                assert user is not None, "failed to create orcid user"
                _record_user_token_issuance(mdb, user.username)
                access_token_expires = timedelta(**ACCESS_TOKEN_EXPIRES.model_dump())
                access_token = create_access_token(
                    data={"sub": f"user:{user.username}"},
                    expires_delta=access_token_expires,
                )

            except PyJWTError:
                raise credentials_exception
        else:  # form_data.client_secret
            site = authenticate_site_client(
                mdb, form_data.client_id, form_data.client_secret
            )
            if not site:
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail="Incorrect client_id or client_secret",
                    headers={"WWW-Authenticate": "Bearer"},
                )
            _record_site_client_token_issuance(mdb, form_data.client_id)
            # TODO make below an absolute time
            access_token_expires = timedelta(**ACCESS_TOKEN_EXPIRES.model_dump())
            access_token = create_access_token(
                data={"sub": f"client:{form_data.client_id}"},
                expires_delta=access_token_expires,
            )
    return {
        "access_token": access_token,
        "token_type": "bearer",
        "expires": ACCESS_TOKEN_EXPIRES.model_dump(),
    }


@router.get(
    "/users/me",
    response_model=User,
    response_model_exclude_unset=True,
    name="Get User Information",
    description="Get information about the logged-in user",
)
async def read_users_me(current_user: User = Depends(get_current_active_user)):
    return current_user


# TODO: Consider using the normal "allowance" system instead of relying on a special site.
def check_can_create_user(requester: User):
    if not is_admin(requester):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="only admins for site nmdc-runtime-useradmin are allowed to create users.",
        )


def is_admin(user: User):
    """Checks whether the specified user is an admin of the Runtime."""

    if isinstance(user.site_admin, list):
        # Check whether the specified user is an admin of the special
        # site whose administrators are all Runtime admins. This is
        # what distinguishes a Runtime admin from a regular user.
        special_site_name = "nmdc-runtime-useradmin"
        return special_site_name in user.site_admin
    return False


def _update_user_password(
    mdb: pymongo.database.Database, username: str, new_password: str
) -> None:
    """
    Updates the password of the user (having the specified username) to be the hashed version
    of the new password passed in. Also updates the `password_updated_at` timestamp to be now.
    """
    hashed_password = get_password_hash(new_password)
    updated_at = now()
    result = mdb.users.update_one(
        {"username": username},
        {
            "$set": {
                "hashed_password": hashed_password,
                "password_updated_at": updated_at,
            }
        },
    )
    if result.matched_count == 0:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"User '{username}' not found.",
        )


@router.patch(
    "/users/me/password",
    status_code=status.HTTP_200_OK,
    name="Update your password",
    description="Updates the password of the currently logged-in user",
)
def update_my_password(
    body: UserPasswordUpdateIn,
    current_user_and_prefix: tuple[UserInDB, str] = Depends(
        get_current_active_user_and_subject_prefix
    ),
    mdb: pymongo.database.Database = Depends(get_mongo_db),
):
    # Note: Site clients and users are stored in two different collections, and there is nothing
    #       preventing a user from being given the same name as a site client. So, here, we
    #       ensure that we're dealing with a normal user.
    current_user, subject_prefix = current_user_and_prefix
    if subject_prefix != "user:":
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Site clients cannot use this API endpoint to update their passwords.",
        )

    # Require the user to submit their current password, so that someone who has obtained
    # only the user's access token cannot change the user's password from underneath them.
    #
    # Note: If this were a login endpoint, we wouldn't provide such a specific error message;
    #       however, this endpoint is only accessible to visitors that already have a token.
    #
    try:
        is_current_password_valid = verify_password(
            body.current_password, current_user.hashed_password
        )
    except (PasswordValueError, PasswordSizeError):
        is_current_password_valid = False

    if not is_current_password_valid:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Current password is incorrect.",
        )

    _update_user_password(mdb, current_user.username, body.new_password)
    return PlainTextResponse(
        content=f"Password for user '{current_user.username}' has been updated."
    )


@router.post(
    "/users",
    status_code=status.HTTP_201_CREATED,
    response_model=User,
    name="Create User",
    description="Create new user (Admin Only)",
)
def create_user(
    user_in: UserIn,
    requester: User = Depends(get_current_active_user),
    mdb: pymongo.database.Database = Depends(get_mongo_db),
):
    check_can_create_user(requester)
    created_at = now()
    mdb.users.insert_one(
        UserInDB(
            **user_in.model_dump(),
            hashed_password=get_password_hash(user_in.password),
            user_created_at=created_at,
            password_updated_at=created_at,
        ).model_dump(exclude_unset=True)
    )
    return mdb.users.find_one({"username": user_in.username})


@router.put(
    "/users",
    status_code=status.HTTP_200_OK,
    response_model=User,
    name="Update User",
    description="Update information about the user having the specified username (Admin Only)",
)
def update_user(
    user_in: UserUpdateIn,
    requester: User = Depends(get_current_active_user),
    mdb: pymongo.database.Database = Depends(get_mongo_db),
):
    check_can_create_user(requester)

    # Dump the validated, submitted user object (except for any password) into a dictionary.
    user_dict = user_in.model_dump(exclude_unset=True, exclude={"password"})

    # If the validated, submitted user object included a password, compute the password's hash
    # and add _that_ (not the plain-text password that was originally submitted) to the dictionary.
    if user_in.password:
        user_dict["hashed_password"] = get_password_hash(user_in.password)
        user_dict["password_updated_at"] = now()

    # In the `users` document having the specified username, set all of its fields
    # so they match those of the dictionary we built above.
    username = user_in.username
    result = mdb.users.update_one({"username": username}, {"$set": user_dict})
    if result.matched_count == 0:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"User '{username}' not found.",
        )
    return mdb.users.find_one({"username": username})


@router.patch(
    "/admin/users/password",
    status_code=status.HTTP_200_OK,
    name="Update the password of a user",
    description="Update the password for the specified user (Admin Only)",
)
def admin_update_user_password(
    body: AdminUserPasswordUpdateIn,
    requester: User = Depends(get_current_active_user),
    mdb: pymongo.database.Database = Depends(get_mongo_db),
):
    if not is_admin(requester):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only admins can update the password of an arbitrary user.",
        )
    _update_user_password(mdb, body.username, body.new_password)
    return PlainTextResponse(
        content=f"Password for user '{body.username}' has been updated."
    )


@router.get(
    "/admin/users",
    response_model=list[TimestampedUser],
    name="List users",
    description="List all users",
)
def get_users(
    requester: User = Depends(get_current_active_user),
    mdb: pymongo.database.Database = Depends(get_mongo_db),
):
    """
    Get a list of all Runtime users, sorted by username (ascending).
    """
    if not is_admin(requester):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only Runtime admins can list users.",
        )
    return list(mdb.users.find().sort("username", 1))
