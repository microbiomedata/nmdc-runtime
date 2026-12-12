"""
Note: The `ensure_alldocs_collection_has_been_materialized` and `ensure_test_resources` function
      definitions in this file were moved from the `tests/test_api/test_endpoints.py` file (which
      is 4,000 lines long) so things could import these functions/fixtures without having to import
      the entire 4,000-line file (and everything that _it_ imports).
"""

import os
from functools import lru_cache


@lru_cache(maxsize=1)
def _get_test_credentials() -> tuple[str, str, str, str]:
    """
    Helper function that generates and returns user credentials and client credentials,
    in both plain text and hashed form. Notice that the output is cached. This is so
    tests that require user/client credentials don't have to incur the cost of performing
    the relatively expensive "bcrypt" hashing each time they request credentials.
    """

    from nmdc_runtime.api.core.auth import get_password_hash
    from nmdc_runtime.api.core.util import generate_secret

    password = generate_secret()
    client_secret = generate_secret()
    return (
        password,
        get_password_hash(password),
        client_secret,
        get_password_hash(client_secret),
    )


def ensure_alldocs_collection_has_been_materialized(
    force_refresh_of_alldocs: bool = False,
):
    r"""
    This function can be used to ensure the "alldocs" collection has been materialized.

    :param bool force_refresh_of_alldocs: Whether you want to force a refresh of the "alldocs" collection,
                                          regardless of whether it is empty or not. By default, this function
                                          will only refresh the "alldocs" collection if it is empty.
    """
    from nmdc_runtime.api.db.mongo import get_mongo_db
    from nmdc_runtime.util import ensure_unique_id_indexes

    mdb = get_mongo_db()
    ensure_unique_id_indexes(mdb)
    # If the "alldocs" collection has already been materialized and the call doesn't want to force
    # it to be refreshed, return.
    if mdb.alldocs.estimated_document_count() > 0 and not force_refresh_of_alldocs:
        print(
            "ensure_alldocs_collection_has_been_materialized: `alldocs` collection already materialized"
        )
        return

    # Note: We only import these when execution gets to this point (i.e. in the case in which
    #       we actually do need to materialize the "alldocs" cache collection), since these
    #       are relatively heavy imports (they add time to execution).
    from dagster import build_op_context
    from nmdc_runtime.site.ops.alldocs import materialize_alldocs
    from nmdc_runtime.site.resources import mongo_resource

    print("materializing alldocs...")
    materialize_alldocs(
        build_op_context(
            resources={
                "mongo": mongo_resource.configured(
                    {
                        "dbname": os.getenv("MONGO_DBNAME"),
                        "host": os.getenv("MONGO_HOST"),
                        "password": os.getenv("MONGO_PASSWORD"),
                        "username": os.getenv("MONGO_USERNAME"),
                    }
                )
            }
        )
    )


def ensure_test_resources(mdb):
    from nmdc_runtime.api.models.job import Job

    # Import `user` before `site` to avoid the circular import in `nmdc_runtime.api.models`.
    from nmdc_runtime.api.models.user import UserInDB
    from nmdc_runtime.api.models.site import SiteClientInDB, SiteInDB

    password, hashed_password, client_secret, hashed_client_secret = (
        _get_test_credentials()
    )
    username = "testuser"
    site_id = "testsite"
    mdb.users.replace_one(
        {"username": username},
        UserInDB(
            username=username,
            hashed_password=hashed_password,
            site_admin=[site_id],
        ).model_dump(exclude_unset=True),
        upsert=True,
    )

    client_id = "testsite-testclient"
    mdb.sites.replace_one(
        {"id": site_id},
        SiteInDB(
            id=site_id,
            clients=[
                SiteClientInDB(
                    id=client_id,
                    hashed_secret=hashed_client_secret,
                )
            ],
        ).model_dump(),
        upsert=True,
    )
    wf_id = "test"
    job_id = "nmdc:fk0jb83"
    prev_ops = {"metadata.job.id": job_id, "metadata.site_id": site_id}
    mdb.operations.delete_many(prev_ops)
    job = Job(**{"id": job_id, "workflow": {"id": wf_id}, "config": {}, "claims": []})
    mdb.jobs.replace_one(
        {"id": job_id}, job.model_dump(exclude_unset=True), upsert=True
    )
    mdb["minter.requesters"].replace_one({"id": site_id}, {"id": site_id}, upsert=True)
    ensure_alldocs_collection_has_been_materialized()
    return {
        "site_client": {
            "site_id": site_id,
            "client_id": client_id,
            "client_secret": client_secret,
        },
        "user": {"username": username, "password": password},
        "job": job.model_dump(exclude_unset=True),
    }
