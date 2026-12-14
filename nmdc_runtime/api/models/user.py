import logging
from datetime import datetime
from typing import Annotated, List, Optional, Union

import pymongo.database
from fastapi import Depends, HTTPException, status
import jwt
from jwt.exceptions import ExpiredSignatureError, PyJWTError
from pydantic import AfterValidator, BaseModel, ConfigDict, Field

from nmdc_runtime.api.core.auth import (
    verify_password,
    SECRET_KEY,
    ALGORITHM,
    JWT_CLAIM_ERRORS,
    oauth2_scheme,
    credentials_exception,
    TokenData,
    bearer_scheme,
)

from nmdc_runtime.api.models.site import get_site

from nmdc_runtime.api.db.mongo import get_mongo_db


class User(BaseModel):
    username: str
    email: Optional[str] = None
    full_name: Optional[str] = None
    site_admin: Optional[List[str]] = []
    disabled: Optional[bool] = False


class UserInDB(User):
    hashed_password: str
    user_created_at: Optional[datetime] = None
    password_updated_at: Optional[datetime] = None
    token_issued_at: Optional[datetime] = None


class TimestampedUser(User):
    """A user record that includes event timestamps designed for administrative use.

    In addition to the fields of a `User`, this model includes timestamps that
    administrators can use to audit account usage.
    """

    user_created_at: Optional[datetime] = None
    password_updated_at: Optional[datetime] = None
    token_issued_at: Optional[datetime] = None


def validate_password_utf8_byte_length(password: str) -> str:
    """Validate that the UTF-8 encoding of `password` does not exceed bcrypt's 72-byte limit."""
    if len(password.encode("utf-8")) > 72:
        raise ValueError("Password must not exceed 72 bytes when UTF-8 encoded.")
    return password


# Docs: https://pydantic.dev/docs/validation/latest/concepts/validators/#field-after-validator
PasswordStr = Annotated[str, AfterValidator(validate_password_utf8_byte_length)]


class UserIn(User):
    """Request payload for updating an existing user, requiring a password."""

    password: PasswordStr


class UserUpdateIn(User):
    """Request payload for updating an existing user, without requiring a password."""

    password: Optional[PasswordStr] = None


class UserPasswordUpdateIn(BaseModel):
    """The request payload for a user updating their own password."""

    # Disallow payloads that contain fields other than the ones defined here.
    model_config = ConfigDict(extra="forbid")

    # The user submitting the request must specify its current password.
    #
    # We require this so that, if someone else gets a hold of a user's access token, that person
    # cannot update the user's password unless they also have this other piece of information.
    #
    # Note: We don't use the `PasswordStr` type here because that imposes a 72-byte max length
    #       on the user's plain text password, and users who defined their passwords before we
    #       introduced that maximum length would not be able to specify their current password.
    #
    current_password: str = Field(
        ...,
        min_length=1,
        description="The current password for your account.",
        examples=["current_password_42!"],
    )

    # The user submitting the request must specify its new (future) password.
    new_password: PasswordStr = Field(
        ...,
        min_length=8,
        description="The new password for your account.",
        examples=["new_password_42!"],
    )


class AdminUserPasswordUpdateIn(BaseModel):
    """The request payload for an admin updating a user's password."""

    # Disallow payloads that contain fields other than the ones defined here.
    model_config = ConfigDict(extra="forbid")

    # The admin submitting the request must specify the user by its username.
    username: str = Field(
        ...,
        min_length=1,
        description="The username of the user whose password you want to update.",
        examples=["jean@example.com"],
    )

    # The admin must specify the user's new (future) password.
    new_password: PasswordStr = Field(
        ...,
        min_length=8,
        description="The new password for the user.",
        examples=["new_password_42!"],
    )


def get_user(mdb, username: str) -> Optional[UserInDB]:
    r"""
    Returns the user having the specified username.
    """

    user = mdb.users.find_one({"username": username})
    if user is not None:
        return UserInDB(**user)


def authenticate_user(mdb, username: str, password: str) -> Union[UserInDB, bool]:
    r"""
    Returns the user, if any, having the specified username/password combination.
    """

    user = get_user(mdb, username)
    if not user:
        return False
    if not verify_password(password, user.hashed_password):
        return False
    return user


async def get_current_user_and_subject_prefix(
    token: str = Depends(oauth2_scheme),
    bearer_credentials: str = Depends(bearer_scheme),
    mdb: pymongo.database.Database = Depends(get_mongo_db),
) -> tuple[UserInDB, str]:
    r"""
    Returns a `(user, subject_prefix)` tuple based upon the provided token.

    If the token belongs to a site client, the returned user is an ephemeral "user"
    whose username is the site client's `client_id`, and `subject_prefix` is `"client:"`.

    Raises an exception if the token is invalid.

    Reference: The following web page contains information about JWT claims:
               https://auth0.com/docs/secure/tokens/json-web-tokens/json-web-token-claims
    """

    # Define some exceptions, which contain actionable—but not sensitive—information.
    invalid_subject_exception = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Access token is invalid. Please log in again.",
        headers={"WWW-Authenticate": "Bearer"},
    )
    invalid_claims_exception = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Access token is invalid. Please log in again.",
        headers={"WWW-Authenticate": "Bearer"},
    )
    invalid_token_exception = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Access token is invalid. Please log in again.",
        headers={"WWW-Authenticate": "Bearer"},
    )
    invalidated_token_exception = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Access token has been invalidated. Please log in again.",
        headers={"WWW-Authenticate": "Bearer"},
    )
    expired_token_exception = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Access token has expired. Please log in again.",
        headers={"WWW-Authenticate": "Bearer"},
    )
    invalid_or_missing_token_exception = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Access token is invalid or missing. Please log in again.",
        headers={"WWW-Authenticate": "Bearer"},
    )

    # Check whether there is a token, and whether it has been invalidated.
    if token is None:
        raise invalid_or_missing_token_exception
    elif mdb.invalidated_tokens.find_one({"_id": token}):
        raise invalidated_token_exception

    # Validate the signature of the JWT and extract its payload.
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
    except ExpiredSignatureError as e:
        logging.exception(e)
        raise expired_token_exception
    except JWT_CLAIM_ERRORS as e:
        logging.exception(e)
        raise invalid_claims_exception
    except (PyJWTError, AttributeError) as e:
        logging.exception(e)
        raise invalid_token_exception

    # Extract the prefix and the username from the subject.
    subject: Optional[str] = payload.get("sub", None)
    if isinstance(subject, str):
        if subject.startswith("user:"):
            subject_prefix = "user:"
        elif subject.startswith("client:"):
            subject_prefix = "client:"
        else:
            logging.warning("The subject contains an invalid prefix.")
            raise invalid_subject_exception
        username = subject.removeprefix(subject_prefix)
        if username == "":
            logging.warning("The subject contains nothing after the prefix.")
            raise invalid_subject_exception
    else:
        logging.warning("The subject is not a string.")
        raise invalid_subject_exception
    token_data = TokenData(subject=username)

    # Coerce a "client" into a "user"
    # TODO: consolidate the client/user distinction.
    if not isinstance(token_data.subject, str):
        logging.warning("The subject is not a string.")
        raise invalid_subject_exception
    elif subject_prefix == "user:":
        user = get_user(mdb, username=token_data.subject)
    elif subject_prefix == "client:":
        # construct a user from the client_id
        user = get_client_user(mdb, client_id=token_data.subject)
    else:
        # Note: We already validate the subject's prefix above, so we expect this case to never occur.
        logging.warning("The subject prefix is not something we recognize.")
        user = None

    if user is None:
        logging.warning(
            f"Failed to resolve token subject '{token_data.subject}' to a user."
        )
        raise invalid_subject_exception
    return user, subject_prefix


async def get_current_user(
    user_and_prefix: tuple[UserInDB, str] = Depends(
        get_current_user_and_subject_prefix
    ),
) -> UserInDB:
    r"""
    Returns a user based upon the provided token.

    If the token belongs to a site client, the returned user is an ephemeral "user"
    whose username is the site client's `client_id`.
    """

    user, _ = user_and_prefix
    return user


def get_client_user(mdb, client_id: str) -> UserInDB:
    r"""
    Returns an ephemeral "user" whose username is the specified `client_id`
    and whose password is the hashed secret of the client; provided that the
    specified `client_id` is associated with a site in the database.

    TODO: Clarify the above summary of the function.
    """

    # Get the site associated with the identified client.
    site = get_site(mdb, client_id)
    if site is None:
        raise credentials_exception

    # Get the client, itself, via the site.
    client = next(client for client in site.clients if client.id == client_id)
    if client is None:
        raise credentials_exception

    # Make an ephemeral "user" whose username matches the client's `id`.
    user = UserInDB(username=client.id, hashed_password=client.hashed_secret)
    return user


async def get_current_active_user_and_subject_prefix(
    user_and_prefix: tuple[UserInDB, str] = Depends(
        get_current_user_and_subject_prefix
    ),
) -> tuple[UserInDB, str]:
    r"""
    Returns the current `(user, subject_prefix)` tuple, provided the user account is not disabled.
    """

    current_user, subject_prefix = user_and_prefix
    if current_user.disabled:
        raise HTTPException(status_code=400, detail="User account is disabled")
    return current_user, subject_prefix


async def get_current_active_user(
    user_and_prefix: tuple[UserInDB, str] = Depends(
        get_current_active_user_and_subject_prefix
    ),
) -> UserInDB:
    r"""
    Returns the current user, provided their user account is not disabled.
    """

    current_user, _ = user_and_prefix
    return current_user
