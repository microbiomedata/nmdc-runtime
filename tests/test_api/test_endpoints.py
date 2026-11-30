import json
import os
import re
from urllib.parse import urlencode

import pytest
import requests
from dagster import build_op_context
from nmdc_runtime.config import IS_LINKED_INSTANCES_ENDPOINT_ENABLED
from starlette import status
from tenacity import wait_random_exponential, stop_after_attempt, retry
from toolz import get_in, pluck

from nmdc_runtime.api.core.auth import get_password_hash
from nmdc_runtime.api.core.metadata import df_from_sheet_in, _validate_changesheet
from nmdc_runtime.api.core.util import generate_secret, dotted_path_for
from nmdc_runtime.api.db.mongo import get_mongo_db
from nmdc_runtime.api.endpoints.util import (
    persist_content_and_get_drs_object,
    strip_oid,
)
from nmdc_runtime.api.models.job import Job, JobOperationMetadata
from nmdc_runtime.api.models.metadata import ChangesheetIn
from nmdc_runtime.api.models.site import SiteInDB, SiteClientInDB
from nmdc_runtime.api.models.user import UserInDB, UserIn, User
from nmdc_runtime.api.models.wfe_file_stages import WorkflowFileStagingCollectionName
from nmdc_runtime.site.ops.alldocs import materialize_alldocs
from nmdc_runtime.site.repository import run_config_frozen__normal_env
from nmdc_runtime.site.resources import (
    get_mongo,
    RuntimeApiSiteClient,
    mongo_resource,
    RuntimeApiUserClient,
)
from nmdc_runtime.util import REPO_ROOT_DIR, ensure_unique_id_indexes, MongoDatabase
from tests.lib.faker import Faker


def ensure_alldocs_collection_has_been_materialized(
    force_refresh_of_alldocs: bool = False,
):
    r"""
    This function can be used to ensure the "alldocs" collection has been materialized.

    :param bool force_refresh_of_alldocs: Whether you want to force a refresh of the "alldocs" collection,
                                          regardless of whether it is empty or not. By default, this function
                                          will only refresh the "alldocs" collection if it is empty.
    """
    mdb = get_mongo_db()
    ensure_unique_id_indexes(mdb)
    # Return if `alldocs` collection has already been materialized, and caller does not want to force a refresh of it.
    if mdb.alldocs.estimated_document_count() > 0 and not force_refresh_of_alldocs:
        print(
            "ensure_alldocs_collection_has_been_materialized: `alldocs` collection already materialized"
        )
        return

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
    username = "testuser"
    password = generate_secret()
    site_id = "testsite"
    mdb.users.replace_one(
        {"username": username},
        UserInDB(
            username=username,
            hashed_password=get_password_hash(password),
            site_admin=[site_id],
        ).model_dump(exclude_unset=True),
        upsert=True,
    )

    client_id = "testsite-testclient"
    client_secret = generate_secret()
    mdb.sites.replace_one(
        {"id": site_id},
        SiteInDB(
            id=site_id,
            clients=[
                SiteClientInDB(
                    id=client_id,
                    hashed_secret=get_password_hash(client_secret),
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


def test_update_operation():
    mdb = get_mongo(run_config_frozen__normal_env).db
    rs = ensure_test_resources(mdb)
    client = RuntimeApiSiteClient(base_url=os.getenv("API_HOST"), **rs["site_client"])
    rv = client.claim_job(rs["job"]["id"])
    assert "id" in rv.json()
    op = rv.json()
    new_op = client.update_operation(op["id"], {"metadata": {"foo": "bar"}}).json()
    assert get_in(["metadata", "site_id"], new_op) == rs["site_client"]["site_id"]
    assert get_in(["metadata", "job", "id"], new_op) == rs["job"]["id"]
    assert get_in(["metadata", "model"], new_op) == dotted_path_for(
        JobOperationMetadata
    )


def test_create_user():
    mdb = get_mongo(run_config_frozen__normal_env).db
    rs = ensure_test_resources(mdb)
    base_url = os.getenv("API_HOST")

    @retry(
        wait=wait_random_exponential(multiplier=1, max=60), stop=stop_after_attempt(3)
    )
    def get_token():
        """

        Randomly wait up to 2^x * 1 seconds between each retry until the range reaches 60
        seconds, then randomly up to 60 seconds afterwards

        """

        _rv = requests.post(
            base_url + "/token",
            data={
                "grant_type": "password",
                "username": rs["user"]["username"],
                "password": rs["user"]["password"],
            },
        )
        token_response = _rv.json()
        return token_response["access_token"]

    headers = {"Authorization": f"Bearer {get_token()}"}

    user_in = UserIn(username="foo", password=generate_secret())
    mdb.users.delete_one({"username": user_in.username})
    mdb.users.update_one(
        {"username": rs["user"]["username"]},
        {"$addToSet": {"site_admin": "nmdc-runtime-useradmin"}},
    )
    rv = requests.request(
        "POST",
        url=(base_url + "/users"),
        headers=headers,
        json=user_in.model_dump(exclude_unset=True),
    )

    try:
        assert rv.status_code == status.HTTP_201_CREATED
        User(**rv.json())
    finally:
        mdb.users.delete_one({"username": user_in.username})
        mdb.users.update_one(
            {"username": rs["user"]["username"]},
            {"$pull": {"site_admin": "nmdc-runtime-useradmin"}},
        )


def test_get_users_forbids_non_admin_client(api_user_client):
    with pytest.raises(requests.HTTPError) as exc_info:
        api_user_client.request("GET", "/admin/users")
    assert exc_info.value.response.status_code == status.HTTP_403_FORBIDDEN


def test_get_users_returns_all_users(api_admin_user_client):
    db = get_mongo_db()
    num_users_in_db = db.get_collection("users").count_documents({})
    assert num_users_in_db > 0

    rv = api_admin_user_client.request("GET", "/admin/users")
    assert rv.status_code == status.HTTP_200_OK
    users_in_response = rv.json()
    assert isinstance(users_in_response, list)
    num_users_in_response = len(users_in_response)
    assert num_users_in_response == num_users_in_db


def test_queries_run_invalid_update(api_user_client):
    # Seed the database
    mdb = get_mongo_db()
    allowances_collection = mdb.get_collection("_runtime.api.allow")
    allow_spec = {
        "username": api_user_client.username,
        "action": "/queries:run(query_cmd:DeleteCommand)",
    }
    allowances_collection.replace_one(allow_spec, allow_spec, upsert=True)
    faker = Faker()
    study_set = mdb.get_collection("study_set")
    study = faker.generate_studies(1)[0]
    assert study_set.count_documents({"id": study["id"]}) == 0
    study_set.insert_one(study)

    # test incorrect update - initial command syntax that brought this issue to light
    with pytest.raises(requests.HTTPError) as exc_info:
        api_user_client.request(
            "POST",
            "/queries:run",
            {
                "update": "study_set",
                "updates": [
                    {
                        "q": {"id": "nmdc:sty-11-hhkbcg72"},
                        "u": {"$unset": "notes"},
                    }
                ],
            },
        )
    expected_response = {
        "detail": [
            {
                "index": 0,
                "code": 9,
                "errmsg": 'Modifiers operate on fields but we found type string instead. For example: {$mod: {<field>: ...}} not {$unset: "notes"}',
            }
        ]
    }
    assert exc_info.value.response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
    assert exc_info.value.response.json() == expected_response

    # test incorrect delete
    with pytest.raises(requests.HTTPError) as exc_info:
        api_user_client.request(
            "POST",
            "/queries:run",
            {"delete": "study_set", "deletes": [{"id": "nmdc:sty-11-hhkbcg72"}]},
        )
    expected_response = {
        "detail": [
            {
                "type": "missing",
                "loc": ["body", "FindCommand", "find"],
                "msg": "Field required",
                "input": {
                    "delete": "study_set",
                    "deletes": [{"id": "nmdc:sty-11-hhkbcg72"}],
                },
            },
            {
                "type": "missing",
                "loc": ["body", "AggregateCommand", "aggregate"],
                "msg": "Field required",
                "input": {
                    "delete": "study_set",
                    "deletes": [{"id": "nmdc:sty-11-hhkbcg72"}],
                    "cursor": {"batchSize": 25},
                },
            },
            {
                "type": "missing",
                "loc": ["body", "AggregateCommand", "pipeline"],
                "msg": "Field required",
                "input": {
                    "delete": "study_set",
                    "deletes": [{"id": "nmdc:sty-11-hhkbcg72"}],
                    "cursor": {"batchSize": 25},
                },
            },
            {
                "type": "missing",
                "loc": ["body", "GetMoreCommand", "getMore"],
                "msg": "Field required",
                "input": {
                    "delete": "study_set",
                    "deletes": [{"id": "nmdc:sty-11-hhkbcg72"}],
                },
            },
            {
                "type": "missing",
                "loc": ["body", "CollStatsCommand", "collStats"],
                "msg": "Field required",
                "input": {
                    "delete": "study_set",
                    "deletes": [{"id": "nmdc:sty-11-hhkbcg72"}],
                },
            },
            {
                "type": "missing",
                "loc": ["body", "CountCommand", "count"],
                "msg": "Field required",
                "input": {
                    "delete": "study_set",
                    "deletes": [{"id": "nmdc:sty-11-hhkbcg72"}],
                },
            },
            {
                "type": "missing",
                "loc": ["body", "DeleteCommand", "deletes", 0, "q"],
                "msg": "Field required",
                "input": {"id": "nmdc:sty-11-hhkbcg72"},
            },
            {
                "type": "missing",
                "loc": ["body", "DeleteCommand", "deletes", 0, "limit"],
                "msg": "Field required",
                "input": {"id": "nmdc:sty-11-hhkbcg72"},
            },
            {
                "type": "missing",
                "loc": ["body", "UpdateCommand", "update"],
                "msg": "Field required",
                "input": {
                    "delete": "study_set",
                    "deletes": [{"id": "nmdc:sty-11-hhkbcg72"}],
                },
            },
            {
                "type": "missing",
                "loc": ["body", "UpdateCommand", "updates"],
                "msg": "Field required",
                "input": {
                    "delete": "study_set",
                    "deletes": [{"id": "nmdc:sty-11-hhkbcg72"}],
                },
            },
        ]
    }
    assert exc_info.value.response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
    assert exc_info.value.response.json() == expected_response

    # 🧹 Clean up.
    allowances_collection.delete_many(allow_spec)
    study_set.delete_many({"id": study["id"]})


def test_update_user():
    mdb = get_mongo(run_config_frozen__normal_env).db
    rs = ensure_test_resources(mdb)
    base_url = os.getenv("API_HOST")

    # Try up to three times, waiting for up to 60 seconds between each attempt.
    @retry(
        wait=wait_random_exponential(multiplier=1, max=60), stop=stop_after_attempt(3)
    )
    def get_token():
        """
        Fetch an auth token from the Runtime API.
        """

        _rv = requests.post(
            base_url + "/token",
            data={
                "grant_type": "password",
                "username": rs["user"]["username"],
                "password": rs["user"]["password"],
            },
        )
        token_response = _rv.json()
        return token_response["access_token"]

    headers = {"Authorization": f"Bearer {get_token()}"}

    user_in1 = UserIn(username="foo", password="oldpass")
    mdb.users.delete_one({"username": user_in1.username})
    mdb.users.update_one(
        {"username": rs["user"]["username"]},
        {"$addToSet": {"site_admin": "nmdc-runtime-useradmin"}},
    )
    rv_create = requests.request(
        "POST",
        url=(base_url + "/users"),
        headers=headers,
        json=user_in1.model_dump(exclude_unset=True),
    )

    u1 = mdb.users.find_one({"username": user_in1.username})

    user_in2 = UserIn(username="foo", password="newpass")

    rv_update = requests.request(
        "PUT",
        url=(base_url + "/users"),
        headers=headers,
        json=user_in2.model_dump(exclude_unset=True),
    )

    u2 = mdb.users.find_one({"username": user_in2.username})
    try:
        assert rv_create.status_code == status.HTTP_201_CREATED
        assert rv_update.status_code == status.HTTP_200_OK
        assert u1["hashed_password"] != u2["hashed_password"]

    finally:
        mdb.users.delete_one({"username": user_in1.username})
        mdb.users.update_one(
            {"username": rs["user"]["username"]},
            {"$pull": {"site_admin": "nmdc-runtime-useradmin"}},
        )


def test_metadata_validate_json_0(api_site_client):
    rv = api_site_client.request(
        "POST",
        "/metadata/json:validate",
        {
            "field_research_site_set": [
                {"id": "nmdc:frsite-11-s2dqk408", "name": "BESC-470-CL2_38_23"},
                {"id": "nmdc:frsite-11-s2dqk408", "name": "BESC-470-CL2_38_23"},
                {"id": "nmdc:frsite-11-s2dqk408", "name": "BESC-470-CL2_38_23"},
            ]
        },
    )
    assert rv.json()["result"] == "errors"


def test_metadata_validate_json_empty_collection(api_site_client):
    rv = api_site_client.request(
        "POST",
        "/metadata/json:validate",
        {"study_set": []},
    )
    assert rv.json()["result"] != "errors"


def test_metadata_validate_json_with_type_attribute(api_site_client):
    rv = api_site_client.request(
        "POST",
        "/metadata/json:validate",
        {"study_set": [], "@type": "Database"},
    )
    assert rv.json()["result"] != "errors"
    rv = api_site_client.request(
        "POST",
        "/metadata/json:validate",
        {"study_set": [], "@type": "nmdc:Database"},
    )
    assert rv.json()["result"] != "errors"


def test_metadata_validate_json_with_unknown_collection(api_site_client):
    rv = api_site_client.request(
        "POST",
        "/metadata/json:validate",
        {"studi_set": []},
    )
    assert rv.json()["result"] == "errors"


def test_metadata_json_submit_rejects_document_containing_broken_reference(
    api_user_client,
):
    # Make sure the `study_set` collection` doesn't already contain documents
    # having the IDs we're going to be using in this test.
    nonexistent_study_id = "nmdc:sty-00-000001"
    my_study_id = "nmdc:sty-00-000002"
    mdb = get_mongo_db()
    study_set = mdb.get_collection("study_set")
    assert (
        study_set.count_documents({"id": {"$in": [my_study_id, nonexistent_study_id]}})
        == 0
    )

    # Generate a study having one of those IDs, and have it _reference_ a non-existent study
    # having the other one of those IDs.
    faker = Faker()
    my_study = faker.generate_studies(
        1, id=my_study_id, part_of=[nonexistent_study_id]
    )[0]

    # 👤 Give the user permission to use this API endpoint if it doesn't already have
    # such permission.
    allowances_collection = mdb.get_collection("_runtime.api.allow")
    user_allowance = {
        "username": api_user_client.username,
        "action": "/metadata/json:submit",
    }
    user_was_not_allowed = allowances_collection.find_one(user_allowance) is None
    if user_was_not_allowed:
        allowances_collection.insert_one(user_allowance)

    # Submit an API request whose payload contains the study.
    #
    # Note: The `api_user_client.request` method raises an exception when
    #       the HTTP response is not a "success" response.
    #
    with pytest.raises(requests.exceptions.HTTPError) as exc:
        api_user_client.request(
            "POST",
            "/metadata/json:submit",
            {"study_set": [my_study]},
        )
    response = exc.value.response
    assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    # Assert that the "detail" property of the response payload contains the words "errors",
    # "study_set" (i.e. the problematic collection), and "part_of" (i.e. the problematic field).
    #
    # Note: The "detail" value is a string representation of the Python dictionary returned
    #       by the `validate_json` function (i.e. its keys are wrapped in single quotes,
    #       not double quotes). It is not a valid JSON string, so we cannot use `json.loads()`
    #       to parse it. I do not know whether that was by design. Maybe I am not accessing
    #       the exception's content in the way its designer intended.
    #
    assert "detail" in response.json()
    detail_str = response.json()["detail"]
    assert isinstance(detail_str, str)
    assert "errors" in detail_str
    assert "study_set" in detail_str
    assert "part_of" in detail_str

    # Assert that the `study_set` collection still does not contain the study we submitted.
    assert study_set.count_documents({"id": my_study_id}) == 0

    # 🧹 Clean up.
    if user_was_not_allowed:
        allowances_collection.delete_one(user_allowance)


def test_json_submit_rejects_payload_introducing_biosample_having_duplicate_name_under_same_study(
    api_user_client,
):
    faker = Faker()
    study_a, study_b = faker.generate_studies(2)
    biosample_a, biosample_b, biosample_c = faker.generate_biosamples(
        quantity=3,
        name="recurring_name",
        associated_studies=[study_a["id"]],
    )
    study_ids = [study_a["id"], study_b["id"]]
    biosample_ids = [biosample_a["id"], biosample_b["id"], biosample_c["id"]]

    # Confirm documents having those IDs don't exist in the database yet.
    db = get_mongo_db()
    study_set = db.get_collection("study_set")
    biosample_set = db.get_collection("biosample_set")
    assert study_set.count_documents({"id": {"$in": study_ids}}) == 0
    assert biosample_set.count_documents({"id": {"$in": biosample_ids}}) == 0

    # 👤 Give the user permission to use this API endpoint if it doesn't already have such permission.
    allowances_collection = db.get_collection("_runtime.api.allow")
    user_allowance = {"username": api_user_client.username, "action": "/metadata/json:submit"}
    user_was_not_allowed = allowances_collection.find_one(user_allowance) is None
    if user_was_not_allowed:
        allowances_collection.insert_one(user_allowance)

    # We use a try/finally block so we can clean up the database even if an assertion fails.
    try:
        # Insert both studies and the first biosample into the database.
        study_set.insert_many([study_a, study_b])
        biosample_set.insert_one(biosample_a)

        # Try using the API endpoint to introduce the second biosample.
        with pytest.raises(requests.exceptions.HTTPError) as exc:
            api_user_client.request(
                "POST",
                "/metadata/json:submit",
                {"biosample_set": [biosample_b]},
            )
        response = exc.value.response
        assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

        # Assert that the biosample_set collection does not contain the biosample we submitted.
        assert biosample_set.count_documents({"id": biosample_b["id"]}) == 0

        # At this point, we've shown that the endpoint rejects it when the submitted biosample has the
        # same name as an _existing_ one (associated with the same study). Next, we'll show that the
        # endpoint rejects it when submitted two biosamples (associated with the same study) have the
        # same name, although no biosample in the database (associated with that study) has that name.

        # Associate the second and third biosamples with a different study from the first biosample.
        biosample_b["associated_studies"] = [study_b["id"]]
        biosample_c["associated_studies"] = [study_b["id"]]

        # Try using the API endpoint to introduce the second and third biosamples.
        with pytest.raises(requests.exceptions.HTTPError) as exc:
            api_user_client.request(
                "POST",
                "/metadata/json:submit",
                {"biosample_set": [biosample_b, biosample_c]},
            )
        response = exc.value.response
        assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

        # Assert that the biosample_set collection does not contain the biosample we submitted.
        assert biosample_set.count_documents(
            {"id": {"$in": [biosample_b["id"], biosample_c["id"]]}}
        ) == 0

    # Clean up: Delete all inserted studies and biosamples (only one biosample was ever inserted),
    #           and delete the allowance (if one was inserted).
    #
    # TODO: Since the endpoint uses Dagster to perform the insertions, there may be a race condition
    #       where these deletions are performed before Dagster has even performed the insertions.
    #
    finally:
        study_set.delete_many({"id": {"$in": study_ids}})
        biosample_set.delete_many({"id": {"$in": biosample_ids}})
        if user_was_not_allowed is True:
            allowances_collection.delete_one(user_allowance)

# TODO: Add a test that demonstrates the "success" behavior of the `/metadata/json:submit` API endpoint.
#       Note that that behavior involves Dagster.


def test_submit_changesheet():
    sheet_in = ChangesheetIn(
        name="sheet",
        content_type="text/tab-separated-values",
        text="id\taction\tattribute\tvalue\nnmdc:bsm-12-7mysck21\tupdate\tassociated_studies\tnmdc:sty-11-pzmd0x14\n",
    )
    mdb = get_mongo_db()
    rs = ensure_test_resources(mdb)
    if not mdb.biosample_set.find_one({"id": "nmdc:bsm-12-7mysck21"}):
        mdb.biosample_set.insert_one(
            json.loads(
                (
                    REPO_ROOT_DIR / "tests" / "files" / "nmdc_bsm-12-7mysck21.json"
                ).read_text()
            )
        )
    if not mdb.study_set.find_one({"id": "nmdc:sty-11-pzmd0x14"}):
        mdb.study_set.insert_one(
            json.loads(
                (
                    REPO_ROOT_DIR / "tests" / "files" / "nmdc_sty-11-pzmd0x14.json"
                ).read_text()
            )
        )
    df_change = df_from_sheet_in(sheet_in, mdb)
    _ = _validate_changesheet(df_change, mdb)

    # clear objects collection to avoid strange duplicate key error.
    mdb.objects.delete_many({})

    drs_obj_doc = persist_content_and_get_drs_object(
        content=sheet_in.text,
        username=rs["user"]["username"],
        filename=re.sub(r"[^A-Za-z0-9._\-]", "_", sheet_in.name),
        content_type=sheet_in.content_type,
        description="changesheet",
        id_ns="changesheets",
    )
    mdb.objects.delete_one({"id": drs_obj_doc["id"]})
    assert True


def test_get_class_name_and_collection_names_by_doc_id():
    base_url = os.getenv("API_HOST")

    # Seed the database.
    mdb = get_mongo_db()
    study_set_collection = mdb.get_collection(name="study_set")
    my_study = {"id": "nmdc:sty-1-foobar", "type": "nmdc:Study"}
    study_set_collection.replace_one(my_study, my_study, upsert=True)

    # Valid `id`, and the document exists in database.
    id_ = my_study["id"]
    response = requests.request(
        "GET", f"{base_url}/nmdcschema/ids/{id_}/collection-name"
    )
    body = response.json()
    assert response.status_code == 200
    assert body["id"] == id_
    assert body["collection_name"] == "study_set"

    # Valid `id`, but the document does not exist in database.
    id_ = "nmdc:sty-1-bazqux"
    response = requests.request(
        "GET", f"{base_url}/nmdcschema/ids/{id_}/collection-name"
    )
    assert response.status_code == 404

    # Invalid `id` (because "foo" is an invalid typecode).
    id_ = "nmdc:foo-1-foobar"
    response = requests.request(
        "GET", f"{base_url}/nmdcschema/ids/{id_}/collection-name"
    )
    assert response.status_code == 404


@pytest.fixture
def docs_one_fake_study() -> list[dict]:
    """Provide a study that neither influences—nor is influenced by—any documents."""
    mdb = get_mongo_db()
    faker = Faker()
    study_a = faker.generate_studies(quantity=1, part_of=[])[0]
    study_set = mdb.get_collection(name="study_set")
    assert study_set.count_documents({"id": study_a["id"]}) == 0
    return [study_a]


@pytest.mark.skipif(
    not IS_LINKED_INSTANCES_ENDPOINT_ENABLED, reason="Target endpoint is disabled"
)
@pytest.mark.parametrize("seeded_db", ["docs_one_fake_study"], indirect=True)
def test_get_linked_instances_returns_unsuccessful_status_code_when_any_subject_does_not_exist(
    api_user_client, docs_one_fake_study, seeded_db: MongoDatabase
):
    """
    This test demonstrates that the `/nmdcschema/linked_instances` API endpoint returns an
    unsuccessful status code when the request contains an `id` that does not exist in the
    database; and that that is the case whether that `id` is submitted on its own or as
    part of a list of `id`s (even if some of the other `id`s in the list _do_ exist).
    """

    fake_study_nonexistent_in_mdb = "nmdc:sty-00-00000x"
    assert (
        seeded_db.get_collection("study_set").count_documents(
            {"id": fake_study_nonexistent_in_mdb}
        )
        == 0
    )
    # Request the `id`s of documents related to only that nonexistent study.
    #
    # Note: The `api_user_client` fixture's `request` method will raise an
    #       exception if the server responds with an unsuccessful status code.
    #
    with pytest.raises(requests.exceptions.HTTPError) as exc_info:
        api_user_client.request(
            "GET",
            f"/nmdcschema/linked_instances/?ids={fake_study_nonexistent_in_mdb}",
        )
    assert exc_info.value.response.status_code == status.HTTP_404_NOT_FOUND

    # Submit the same request, but specify _both_ the existing study's `id`
    # and the nonexistent study's `id`.
    fake_study_in_mdb = docs_one_fake_study[0]["id"]
    assert (
        seeded_db.get_collection("study_set").count_documents({"id": fake_study_in_mdb})
        == 1
    )
    with pytest.raises(requests.exceptions.HTTPError) as exc_info:
        api_user_client.request(
            "GET",
            (
                f"/nmdcschema/linked_instances/?ids={fake_study_in_mdb}&ids={fake_study_nonexistent_in_mdb}"
            ),  # two ids
        )

    assert exc_info.value.response.status_code == status.HTTP_404_NOT_FOUND


@pytest.mark.skipif(
    not IS_LINKED_INSTANCES_ENDPOINT_ENABLED, reason="Target endpoint is disabled"
)
@pytest.mark.parametrize("seeded_db", ["docs_one_fake_study"], indirect=True)
def test_get_linked_instances_returns_empty_resources_list_for_isolated_subject(
    api_user_client, docs_one_fake_study, seeded_db
):
    # Request the `id`s of the documents that either influence—or are influenced by—that study.
    fake_study_in_mdb = docs_one_fake_study[0]
    response = api_user_client.request(
        "GET",
        f'/nmdcschema/linked_instances/?ids={fake_study_in_mdb["id"]}',
    )
    # Assert that the response contains an empty "resources" list.
    assert response.status_code == 200
    assert response.json() == {"resources": []}


@pytest.fixture
def fake_studies_and_biosamples_in_mdb():
    # Seed the database with the following interrelated documents (represented
    # here as a Mermaid graph/flowchart within a Markdown fenced code block):
    # Docs: https://mermaid.js.org/syntax/flowchart.html
    r"""
    ```mermaid
    graph BT
        study_a
        study_b --> |part_of| study_a
        biosample_a --> |associated_studies| study_a
        biosample_b --> |associated_studies| study_b
    ```
    """
    mdb = get_mongo_db()
    faker = Faker()
    study_a = faker.generate_studies(1)[0]
    study_b = faker.generate_studies(1, part_of=[study_a["id"]])[0]
    biosample_a = faker.generate_biosamples(1, associated_studies=[study_a["id"]])[0]
    biosample_b = faker.generate_biosamples(1, associated_studies=[study_b["id"]])[0]
    study_ids = [study_a["id"], study_b["id"]]
    biosample_ids = [biosample_a["id"], biosample_b["id"]]
    study_set = mdb.get_collection(name="study_set")
    biosample_set = mdb.get_collection(name="biosample_set")
    assert study_set.count_documents({"id": {"$in": study_ids}}) == 0
    assert biosample_set.count_documents({"id": {"$in": biosample_ids}}) == 0
    study_set.insert_many([study_a, study_b])
    biosample_set.insert_many([biosample_a, biosample_b])
    ensure_alldocs_collection_has_been_materialized(force_refresh_of_alldocs=True)

    yield study_a, study_b, biosample_a, biosample_b

    # 🧹 Clean up: Delete the documents we created earlier.
    study_set.delete_many({"id": {"$in": study_ids}})
    biosample_set.delete_many({"id": {"$in": biosample_ids}})
    ensure_alldocs_collection_has_been_materialized(force_refresh_of_alldocs=True)


@pytest.mark.skipif(
    not IS_LINKED_INSTANCES_ENDPOINT_ENABLED, reason="Target endpoint is disabled"
)
def test_get_linked_instances_returns_linked_instances(
    api_user_client, fake_studies_and_biosamples_in_mdb
):
    study_a, study_b, biosample_a, biosample_b = fake_studies_and_biosamples_in_mdb
    # Request the `id`s of the documents related to `study_a`, which is upstream of
    # `study_b`, `biosample_a`, and `biosample_b`, and which is downstream of nothing.
    #
    # Note: The API doesn't advertise that the related `id`s will be in any particular order.
    #
    response = api_user_client.request(
        "GET",
        f'/nmdcschema/linked_instances?ids={study_a["id"]}',
    )
    assert response.status_code == 200
    resources = response.json()["resources"]
    resource_ids = set(pluck("id", resources))
    assert resource_ids == {study_b["id"], biosample_a["id"], biosample_b["id"]}
    assert all(
        "_downstream_of" in r for r in resources
    ), "all resources should be downstream of requested `ids`"
    assert not any(
        "_upstream_of" in r for r in resources
    ), "no resources should be upstream of requested `ids`"

    # Request the `id`s of the documents related to `study_b`, which is upstream of
    # `biosample_b`, and which is downstream of `study_a`.
    response = api_user_client.request(
        "GET",
        f'/nmdcschema/linked_instances?ids={study_b["id"]}',
    )
    assert response.status_code == 200
    resources = response.json()["resources"]
    downstream_resource_ids = set(
        pluck("id", filter(lambda r: "_downstream_of" in r, resources))
    )
    assert downstream_resource_ids == {biosample_b["id"]}
    upstream_resource_ids = set(
        pluck("id", filter(lambda r: "_upstream_of" in r, resources))
    )
    assert upstream_resource_ids == {study_a["id"]}

    # Request the `id`s of the documents related to `biosample_a`, which is downstream of `study_a`,
    # and is not upstream of anything.
    response = api_user_client.request(
        "GET",
        f'/nmdcschema/linked_instances?ids={biosample_a["id"]}',
    )
    assert response.status_code == 200
    resources = response.json()["resources"]
    upstream_resource_ids = set(
        pluck("id", filter(lambda r: "_upstream_of" in r, resources))
    )
    assert upstream_resource_ids == {study_a["id"]}
    assert not any(
        "_downstream_of" in r for r in resources
    ), "no resources should be downstream of requested `ids`"


@pytest.fixture
def docs_study_and_1k_biosamples() -> list[dict]:
    """Provide a study with 1k downstream biosamples."""
    mdb = get_mongo_db()
    faker = Faker()
    study = faker.generate_studies(quantity=1, part_of=[])[0]
    biosamples = faker.generate_biosamples(
        quantity=1_000, associated_studies=[study["id"]]
    )
    assert (
        mdb.get_collection(name="study_set").count_documents({"id": study["id"]}) == 0
    )
    assert (
        mdb.get_collection(name="biosample_set").count_documents(
            {"id": {"$in": [bsm["id"] for bsm in biosamples]}}
        )
        == 0
    )
    return [study] + biosamples


@pytest.mark.skipif(
    not IS_LINKED_INSTANCES_ENDPOINT_ENABLED, reason="Target endpoint is disabled"
)
@pytest.mark.parametrize("seeded_db", ["docs_study_and_1k_biosamples"], indirect=True)
def test_get_linked_instances_pagination(
    api_user_client,
    docs_study_and_1k_biosamples,
    seeded_db: MongoDatabase,
):
    study = docs_study_and_1k_biosamples[0]
    response = api_user_client.request(
        "GET",
        f'/nmdcschema/linked_instances?ids={study["id"]}',
    )
    assert response.status_code == 200
    assert "next_page_token" in response.json()
    page_1_resources = response.json()["resources"]
    page_1_resource_ids = set(pluck("id", page_1_resources))
    page_token = response.json()["next_page_token"]

    response = api_user_client.request(
        "GET",
        f'/nmdcschema/linked_instances?ids={study["id"]}&page_token={page_token}',
    )
    assert response.status_code == 200
    page_2_resources = response.json()["resources"]
    page_2_resource_ids = set(pluck("id", page_2_resources))
    assert (
        page_1_resource_ids & page_2_resource_ids == set()
    ), "page 1 should have entirely different resources than page 2"

    biosample = docs_study_and_1k_biosamples[1]
    response = api_user_client.request(
        "GET",
        f'/nmdcschema/linked_instances?ids={biosample["id"]}',
    )
    assert response.status_code == 200
    assert "next_page_token" not in response.json()

    with pytest.raises(requests.HTTPError) as exc_info:
        api_user_client.request(
            "GET",
            f'/nmdcschema/linked_instances?ids={study["id"]}&page_token=FAKETOKEN',
        )

    assert exc_info.value.response.status_code == status.HTTP_400_BAD_REQUEST


@pytest.mark.skipif(
    not IS_LINKED_INSTANCES_ENDPOINT_ENABLED, reason="Target endpoint is disabled"
)
def test_get_linked_instances_hydration(
    api_user_client,
    fake_studies_and_biosamples_in_mdb,
):
    study_a, _, _, _ = fake_studies_and_biosamples_in_mdb
    response_not_hydrated = api_user_client.request(
        "GET",
        f"/nmdcschema/linked_instances?ids={study_a['id']}&types=nmdc:Biosample",
    )
    assert not any(
        "associated_studies" in r for r in response_not_hydrated.json()["resources"]
    )
    response_hydrated = api_user_client.request(
        "GET",
        f"/nmdcschema/linked_instances?ids={study_a['id']}&types=nmdc:Biosample&hydrate=true",
    )
    assert all("associated_studies" in r for r in response_hydrated.json()["resources"])


class TestFindDataObjectsForStudy:
    r"""
    Tests targeting the `/data_objects/study/{study_id}` API endpoint.
    """

    # Constant IDs that the seeder can use and that seeded database-dependent tests can "expect."
    study_id = "nmdc:sty-00-000001"
    biosample_id = "nmdc:bsm-00-000001"
    data_generation_id = "nmdc:dgns-00-000001"
    data_object_ids = [
        "nmdc:dobj-00-000001",
        "nmdc:dobj-00-000002",
        "nmdc:dobj-00-000003",
    ]
    workflow_execution_ids = ["nmdc:wfmgan-00-000001.1", "nmdc:wfmgan-00-000001.2"]

    @pytest.fixture()
    def seeded_db(self):
        r"""
        Fixture that seeds the database, yields it, and then cleans it up.

        Note: Since this fixture is defined within a class, it is only accessible to tests
              defined within the same class.

        Here is a Mermaid graph/flowchart showing the documents that this fixture inserts into
        the database, and the relationships between those documents.
        Reference: https://mermaid.js.org/syntax/flowchart.html
        ```mermaid
        graph BT
            study
            biosample --> |associated_studies| study
            data_generation --> |associated_studies| study
            data_generation --> |has_input| biosample
            workflow_execution --> |has_input| biosample
            workflow_execution --> |has_output| data_object_a
            workflow_execution --> |has_output| data_object_b
            workflow_execution --> |was_informed_by| data_generation
            data_object_a
            data_object_b
        ```
        """

        faker = Faker()
        study = faker.generate_studies(quantity=1, id=self.study_id)[0]
        biosample = faker.generate_biosamples(
            quantity=1, id=self.biosample_id, associated_studies=[study["id"]]
        )[0]
        data_generation = faker.generate_nucleotide_sequencings(
            quantity=1,
            id=self.data_generation_id,
            associated_studies=[study["id"]],
            has_input=[biosample["id"]],
        )[0]
        data_object_a, data_object_b = faker.generate_data_objects(quantity=2)
        data_object_a["id"] = self.data_object_ids[0]
        data_object_b["id"] = self.data_object_ids[1]
        data_object_a["data_category"] = "instrument_data"
        data_object_b["data_category"] = "processed_data"
        workflow_execution = faker.generate_metagenome_annotations(
            quantity=1,
            id=self.workflow_execution_ids[0],
            has_input=[biosample["id"]],
            has_output=[data_object_a["id"], data_object_b["id"]],
            was_informed_by=[data_generation["id"]],
        )[0]

        mdb = get_mongo_db()
        study_set = mdb.get_collection(name="study_set")
        biosample_set = mdb.get_collection(name="biosample_set")
        data_generation_set = mdb.get_collection(name="data_generation_set")
        data_object_set = mdb.get_collection(name="data_object_set")
        workflow_execution_set = mdb.get_collection(name="workflow_execution_set")

        assert study_set.count_documents({"id": study["id"]}) == 0
        assert biosample_set.count_documents({"id": biosample["id"]}) == 0
        assert data_generation_set.count_documents({"id": data_generation["id"]}) == 0
        assert (
            data_object_set.count_documents(
                {"id": {"$in": [data_object_a["id"], data_object_b["id"]]}}
            )
            == 0
        )
        assert (
            workflow_execution_set.count_documents({"id": workflow_execution["id"]})
            == 0
        )

        study_set.insert_many([study])
        biosample_set.insert_many([biosample])
        data_generation_set.insert_many([data_generation])
        data_object_set.insert_many([data_object_a, data_object_b])
        workflow_execution_set.insert_many([workflow_execution])

        # Update the `alldocs` collection, which is a cache used by the endpoint under test.
        ensure_alldocs_collection_has_been_materialized(force_refresh_of_alldocs=True)

        yield mdb

        # 🧹 Clean up the source of truth collections (and then re-sync the `alldocs` collection).
        study_set.delete_many({"id": study["id"]})
        biosample_set.delete_many({"id": biosample["id"]})
        data_generation_set.delete_many({"id": data_generation["id"]})
        data_object_set.delete_many(
            {"id": {"$in": [data_object_a["id"], data_object_b["id"]]}}
        )
        workflow_execution_set.delete_many({"id": workflow_execution["id"]})
        ensure_alldocs_collection_has_been_materialized(force_refresh_of_alldocs=True)

    def test_returns_404_error_for_nonexistent_study(self, api_site_client):
        r"""
        Confirms the endpoint returns an unsuccessful status code when no `Study` having the specified `id` exists.
        Reference: https://docs.pytest.org/en/stable/reference/reference.html#pytest.raises

        Note: The `api_site_client` fixture's `request` method will raise an exception if the server responds with
            an unsuccessful status code.
        """
        ensure_alldocs_collection_has_been_materialized()
        mdb = get_mongo_db()
        study_set = mdb.get_collection(name="study_set")
        nonexistent_study_id = "nmdc:sty-11-fake"
        assert study_set.count_documents({"id": nonexistent_study_id}) == 0
        with pytest.raises(requests.exceptions.HTTPError) as exc_info:
            api_site_client.request(
                "GET",
                f"/data_objects/study/{nonexistent_study_id}",
            )
        assert exc_info.value.response.status_code == status.HTTP_404_NOT_FOUND

    def test_it_returns_empty_list_for_study_having_no_data_objects(
        self, api_site_client
    ):
        # Seed the test database with a study having no associated data objects.
        mdb = get_mongo_db()
        study_set = mdb.get_collection(name="study_set")
        alldocs = mdb.get_collection(name="alldocs")
        faker = Faker()
        study = faker.generate_studies(quantity=1)[0]
        assert study_set.count_documents({"id": study["id"]}) == 0
        study_set.insert_many([study])

        # Update the `alldocs` collection, which is a cache used by the endpoint under test.
        ensure_alldocs_collection_has_been_materialized(force_refresh_of_alldocs=True)

        # Confirm the endpoint responds with no data objects.
        response = api_site_client.request("GET", f"/data_objects/study/{study['id']}")
        assert response.status_code == 200
        data_objects_by_biosample = response.json()
        assert len(data_objects_by_biosample) == 0

        # Clean up: Delete the documents we created within this test, from the database.
        study_set.delete_many({"id": study["id"]})
        alldocs.delete_many({})

    def test_it_returns_one_data_object_for_study_having_one(
        self, api_site_client, seeded_db
    ):
        # Dissociate all but one of the data objects from the workflow execution.
        workflow_execution_set = seeded_db.get_collection(name="workflow_execution_set")
        workflow_execution_set.update_one(
            {"id": self.workflow_execution_ids[0]},
            {"$set": {"has_output": [self.data_object_ids[0]]}},
        )

        # Update the `alldocs` collection, which is a cache used by the endpoint under test.
        ensure_alldocs_collection_has_been_materialized(force_refresh_of_alldocs=True)

        # Confirm the endpoint responds with the data object we expect.
        response = api_site_client.request(
            "GET", f"/data_objects/study/{self.study_id}"
        )
        assert response.status_code == 200
        data_objects_by_biosample = response.json()
        assert len(data_objects_by_biosample) == 1
        received_biosample = data_objects_by_biosample[0]
        assert received_biosample["biosample_id"] == self.biosample_id
        assert len(received_biosample["data_objects"]) == 1
        received_data_object = received_biosample["data_objects"][0]
        assert received_data_object["id"] == self.data_object_ids[0]

    def test_it_returns_data_objects_for_study_having_multiple(
        self, api_site_client, seeded_db
    ):
        # Confirm the endpoint responds with the data objects we expect.
        response = api_site_client.request(
            "GET", f"/data_objects/study/{self.study_id}"
        )
        assert response.status_code == 200
        data_objects_by_biosample = response.json()
        assert len(data_objects_by_biosample) == 1
        received_biosample = data_objects_by_biosample[0]
        assert received_biosample["biosample_id"] == self.biosample_id
        assert len(received_biosample["data_objects"]) == 2
        received_data_objects = received_biosample["data_objects"]
        assert set(
            [
                self.data_object_ids[0],
                self.data_object_ids[1],
            ]
        ) == set([dobj["id"] for dobj in received_data_objects])

    @pytest.fixture()
    def seeded_db_having_data_object_downstream_from_multiple_biosamples(self, seeded_db):
        """
        This fixture inserts a second `Biosample` (`biosample_b`) upstream of a `DataObject`.

        ```mermaid
        graph
            biosample_b --> |associated_studies| study
            data_generation --> |has_input| biosample_b
            workflow_execution --> |has_input| biosample_b
        ```
        """

        faker = Faker()
        biosample_b = faker.generate_biosamples(
            quantity=1,
            id="nmdc:bsm-00-000002",
            name="biosample_b",  # since biosample names must be unique within a given study
            associated_studies=[self.study_id]
        )[0]
        workflow_execution_set = seeded_db.get_collection(name="workflow_execution_set")
        workflow_execution_set.update_one(
            {"id": self.workflow_execution_ids[0]},
            {"$push": {"has_input": biosample_b["id"]}},
        )
        data_generation_set = seeded_db.get_collection(name="data_generation_set")
        data_generation_set.update_one(
            {"id": self.data_generation_id},
            {"$push": {"has_input": biosample_b["id"]}},
        )
        biosample_set = seeded_db.get_collection(name="biosample_set")
        assert biosample_set.count_documents({"id": biosample_b["id"]}) == 0
        biosample_set.insert_one(biosample_b)

        # Update the `alldocs` collection, which is a cache used by the endpoint under test.
        ensure_alldocs_collection_has_been_materialized(force_refresh_of_alldocs=True)

        yield seeded_db

        # Clean up: Delete the documents we created within this fixture, from the database.
        workflow_execution_set.update_one(
            {"id": self.workflow_execution_ids[0]},
            {"$pull": {"has_input": biosample_b["id"]}},
        )
        data_generation_set.update_one(
            {"id": self.data_generation_id},
            {"$pull": {"has_input": biosample_b["id"]}},
        )
        biosample_set.delete_one({"id": biosample_b["id"]})
        ensure_alldocs_collection_has_been_materialized(force_refresh_of_alldocs=True)

    def test_it_includes_same_data_object_in_each_upstream_biosample_list(
            self, api_site_client, seeded_db_having_data_object_downstream_from_multiple_biosamples
        ):
        """
        This test is focused on the scenario where a given `DataObject` is downstream from two
        `Biosamples` associated with the specified `Study`. This test confirms the `DataObject`
        appears twice in the response payload (i.e. once in each `Biosample`'s list).
        """

        # Confirm the endpoint responds with the data objects we expect.
        response = api_site_client.request(
            "GET", f"/data_objects/study/{self.study_id}"
        )
        assert response.status_code == 200
        data_objects_by_biosample = response.json()
        assert len(data_objects_by_biosample) == 2
        dict_1 = data_objects_by_biosample[0]
        dict_2 = data_objects_by_biosample[1]

        # Confirm the downstream `DataObject` is present in each `Biosample`'s list.
        data_object_ids_from_dict_1 = [dobj["id"] for dobj in dict_1["data_objects"]]
        data_object_ids_from_dict_2 = [dobj["id"] for dobj in dict_2["data_objects"]]
        assert self.data_object_ids[0] in data_object_ids_from_dict_1
        assert self.data_object_ids[0] in data_object_ids_from_dict_2

    @pytest.fixture()
    def seeded_db_with_multi_stage_wfe(self, seeded_db):
        r"""
        Fixture that seeds the database with a second `WorkflowExecution`, which takes the output
        of the first `WorkflowExecution` as its input, and outputs a new `DataObject`.

        ```mermaid
        graph
            workflow_execution_b --> |has_input| (existing data object)
            workflow_execution_b --> |has_output| data_object_c
        ```
        """
        faker = Faker()
        data_object_c = faker.generate_data_objects(
            quantity=1, id=self.data_object_ids[2]
        )[0]
        workflow_execution_b = faker.generate_metagenome_annotations(
            quantity=1,
            id=self.workflow_execution_ids[1],
            has_input=[
                self.data_object_ids[0]
            ],  # the output of the first `WorkflowExecution`
            has_output=[data_object_c["id"]],  # the new `DataObject`
            was_informed_by=[self.data_generation_id],
        )[0]
        workflow_execution_set = seeded_db.get_collection(name="workflow_execution_set")
        assert (
            workflow_execution_set.count_documents({"id": workflow_execution_b["id"]})
            == 0
        )
        workflow_execution_set.insert_many([workflow_execution_b])
        data_object_set = seeded_db.get_collection(name="data_object_set")
        assert data_object_set.count_documents({"id": data_object_c["id"]}) == 0
        data_object_set.insert_many([data_object_c])

        # Update the `alldocs` collection, which is a cache used by the endpoint under test.
        ensure_alldocs_collection_has_been_materialized(force_refresh_of_alldocs=True)

        yield seeded_db

        # Clean up: Delete the documents we created within this fixture, from the database.
        workflow_execution_set.delete_many({"id": workflow_execution_b["id"]})
        data_object_set.delete_many({"id": data_object_c["id"]})
        ensure_alldocs_collection_has_been_materialized(force_refresh_of_alldocs=True)

    def test_it_traverses_multiple_stages_of_workflow_executions(
        self, api_site_client, seeded_db_with_multi_stage_wfe
    ):
        # Confirm the database is seeded the way we expect.
        db = seeded_db_with_multi_stage_wfe  # concise alias
        workflow_execution_set = db.get_collection(name="workflow_execution_set")
        data_object_set = db.get_collection(name="data_object_set")
        assert (
            workflow_execution_set.count_documents(
                {"id": self.workflow_execution_ids[0]}
            )
            == 1
        )
        assert (
            workflow_execution_set.count_documents(
                {"id": self.workflow_execution_ids[1]}
            )
            == 1
        )
        assert data_object_set.count_documents({"id": self.data_object_ids[0]}) == 1
        assert data_object_set.count_documents({"id": self.data_object_ids[1]}) == 1
        assert data_object_set.count_documents({"id": self.data_object_ids[2]}) == 1

        # Confirm the endpoint responds with the data objects we expect.
        response = api_site_client.request(
            "GET", f"/data_objects/study/{self.study_id}"
        )
        assert response.status_code == 200
        data_objects_by_biosample = response.json()
        assert len(data_objects_by_biosample) == 1
        received_biosample = data_objects_by_biosample[0]
        assert received_biosample["biosample_id"] == self.biosample_id
        assert len(received_biosample["data_objects"]) == 3
        received_data_objects = received_biosample["data_objects"]
        received_data_object_ids = [dobj["id"] for dobj in received_data_objects]
        assert self.data_object_ids[0] in received_data_object_ids
        assert self.data_object_ids[1] in received_data_object_ids
        assert self.data_object_ids[2] in received_data_object_ids

    @pytest.fixture()
    def seeded_db_with_data_object_chain(self, seeded_db):
        r"""
        Fixture that seeds the database with a chain where a Biosample is fed as input
        (`has_input` slot) to a NucleotideSequencing process, which produces a DataObject
        as output (`has_output` slot). Then this DataObject is used as input into a
        MetagenomeAnnotation workflow, which produces another DataObject as output.

        ```mermaid
        graph
            biosample --> |has_input| nucleotide_sequencing_process
            nucleotide_sequencing_process --> |has_output| ntseq_dobj
            ntseq_dobj --> |has_input| metagenome_annotation_workflow
            metagenome_annotation_workflow --> |has_output| wfmgan_dobj
        ```
        """
        faker = Faker()

        # Create a NucleotideSequencing DataGeneration that produces a raw data object
        nucleotide_sequencing_id = "nmdc:ntseq-00-000001"
        ntseq_dobj = faker.generate_data_objects(quantity=1, id="nmdc:dobj-00-000004")[
            0
        ]
        ntseq_dobj["data_category"] = "instrument_data"

        nucleotide_sequencing_process = faker.generate_nucleotide_sequencings(
            quantity=1,
            id=nucleotide_sequencing_id,
            has_input=[self.biosample_id],
            has_output=[ntseq_dobj["id"]],
            associated_studies=[self.study_id],
        )[0]

        # Create a MetagenomeAnnotation workflow that takes the
        # NucleotideSequencing DataObject as input
        wfmgan_dobj = faker.generate_data_objects(quantity=1, id="nmdc:dobj-00-000005")[
            0
        ]
        wfmgan_dobj["data_category"] = "processed_data"

        metagenome_annotation_workflow = faker.generate_metagenome_annotations(
            quantity=1,
            has_input=[ntseq_dobj["id"]],
            was_informed_by=[nucleotide_sequencing_id],
            # Use a distinct ID from the workflows in `seeded_db`.
            id="nmdc:wfmgan-00-000003.1",
            has_output=[wfmgan_dobj["id"]],
        )[0]

        data_generation_set = seeded_db.get_collection(name="data_generation_set")
        workflow_execution_set = seeded_db.get_collection(name="workflow_execution_set")
        data_object_set = seeded_db.get_collection(name="data_object_set")

        assert (
            workflow_execution_set.count_documents({"id": metagenome_annotation_workflow["id"]})
            == 0
        )
        data_generation_set.insert_many([nucleotide_sequencing_process])
        workflow_execution_set.insert_many([metagenome_annotation_workflow])
        data_object_set.insert_many([ntseq_dobj, wfmgan_dobj])

        # Update the `alldocs` collection, which is a cache used by the endpoint under test.
        ensure_alldocs_collection_has_been_materialized(force_refresh_of_alldocs=True)

        yield seeded_db

        # Clean up: Delete the documents we created within this fixture, from the database.
        data_generation_set.delete_many({"id": nucleotide_sequencing_process["id"]})
        workflow_execution_set.delete_many({"id": metagenome_annotation_workflow["id"]})
        data_object_set.delete_many(
            {"id": {"$in": [ntseq_dobj["id"], wfmgan_dobj["id"]]}}
        )
        ensure_alldocs_collection_has_been_materialized(force_refresh_of_alldocs=True)

    def test_it_finds_data_objects_in_chain_where_data_objects_are_inputs(
        self, api_site_client, seeded_db_with_data_object_chain
    ):
        r"""
        Test that the endpoint finds DataObjects that are part of a chain where DataObjects
        serve as input to other processes (WorkflowExecution processes), validating functionality
        that allows DataObjects to be connected through has_input/has_output relationships.
        """
        # Access the fixture so my IDE doesn't warn about unused function parameters
        _ = seeded_db_with_data_object_chain

        # Confirm the endpoint responds with all data objects in the chain
        response = api_site_client.request(
            "GET", f"/data_objects/study/{self.study_id}"
        )
        assert response.status_code == 200
        data_objects_by_biosample = response.json()
        assert len(data_objects_by_biosample) == 1
        received_biosample = data_objects_by_biosample[0]
        assert received_biosample["biosample_id"] == self.biosample_id

        # Should find all 4 data objects: original 2, plus 2 from the nucleotide sequencing -> nom analysis chain
        assert len(received_biosample["data_objects"]) == 4
        received_data_objects = received_biosample["data_objects"]
        received_data_object_ids = [dobj["id"] for dobj in received_data_objects]

        # Verify all expected data objects are present
        expected_ids = [
            self.data_object_ids[0],  # original data_object_a
            self.data_object_ids[1],  # original data_object_b
            "nmdc:dobj-00-000004",  # data_object from nucleotide sequencing process
            "nmdc:dobj-00-000005",  # data_object from metagenome annotation workflow
        ]
        assert set(expected_ids) == set(received_data_object_ids)

    @pytest.fixture()
    def seeded_db_with_informed_by_workflow(self, seeded_db):
        r"""
        Fixture that seeds the database with a chain where a Biosample is fed as input
        (`has_input` slot) to a NucleotideSequencing process, which produces a DataObject
        as output (`has_output` slot). Similar to the way in which the database is seeded above,
        the DataObject is used as input into a  MetagenomeAnnotation workflow, which produces
        another DataObject as output. In addition, the NucleotideSequencing process is also
        linked to the MetagenomeAnnotation workflow via the `was_informed_by` slot.

        ```mermaid
        graph
            biosample --> |has_input| nucleotide_sequencing_process
            nucleotide_sequencing_process --> |has_output| data_object_a
            data_object_a --> |has_input| metagenome_annotation_workflow
            metagenome_annotation_workflow --> |has_output| data_object_b
            metagenome_annotation_workflow --> |was_informed_by| nucleotide_sequencing_process
        ```
        """
        faker = Faker()

        # Create a NucleotideSequencing DataGeneration that produces raw data
        nucleotide_sequencing_b_id = "nmdc:ntseq-00-000002"
        data_object_a = faker.generate_data_objects(
            quantity=1, id="nmdc:dobj-00-000006"
        )[0]
        data_object_a["data_category"] = "instrument_data"

        nucleotide_sequencing_b = faker.generate_nucleotide_sequencings(
            quantity=1,
            id=nucleotide_sequencing_b_id,
            has_input=[self.biosample_id],
            has_output=[data_object_a["id"]],
            associated_studies=[self.study_id],
        )[0]

        # Create processed data object
        data_object_b = faker.generate_data_objects(
            quantity=1, id="nmdc:dobj-00-000007"
        )[0]
        data_object_b["data_category"] = "processed_data"

        # Create MetagenomeAnnotation workflow informed by the NucleotideSequencing
        metagenome_annotation_b = faker.generate_metagenome_annotations(
            quantity=1,
            has_input=[data_object_a["id"]],
            was_informed_by=[nucleotide_sequencing_b_id],
            id="nmdc:wfmgan-00-000002.1",
            has_output=[data_object_b["id"]],
        )[0]

        data_generation_set = seeded_db.get_collection(name="data_generation_set")
        workflow_execution_set = seeded_db.get_collection(name="workflow_execution_set")
        data_object_set = seeded_db.get_collection(name="data_object_set")

        data_generation_set.insert_many([nucleotide_sequencing_b])
        workflow_execution_set.insert_many([metagenome_annotation_b])
        data_object_set.insert_many([data_object_a, data_object_b])

        # Update the `alldocs` collection, which is a cache used by the endpoint under test.
        ensure_alldocs_collection_has_been_materialized(force_refresh_of_alldocs=True)

        yield seeded_db

        # Clean up: Delete the documents we created within this fixture, from the database.
        data_generation_set.delete_many({"id": nucleotide_sequencing_b["id"]})
        workflow_execution_set.delete_many({"id": metagenome_annotation_b["id"]})
        data_object_set.delete_many(
            {"id": {"$in": [data_object_a["id"], data_object_b["id"]]}}
        )
        ensure_alldocs_collection_has_been_materialized(force_refresh_of_alldocs=True)

    def test_it_finds_data_objects_via_informed_by_workflow_linking(
        self, api_site_client, seeded_db_with_informed_by_workflow
    ):
        r"""
        Test that the endpoint finds DataObjects through WorkflowExecutions that are
        linked to DataGeneration records via the `was_informed_by` slot, validating
        functionality that processes DataGeneration descendants.
        """
        # Access the fixture so my IDE doesn't warn about unused function parameters
        _ = seeded_db_with_informed_by_workflow

        # Confirm the endpoint responds with data objects found via informed_by linking
        response = api_site_client.request(
            "GET", f"/data_objects/study/{self.study_id}"
        )
        assert response.status_code == 200
        data_objects_by_biosample = response.json()
        assert len(data_objects_by_biosample) == 1
        received_biosample = data_objects_by_biosample[0]
        assert received_biosample["biosample_id"] == self.biosample_id

        # Should find original 2 data objects plus 2 from informed_by workflow chain
        assert len(received_biosample["data_objects"]) == 4
        received_data_objects = received_biosample["data_objects"]
        received_data_object_ids = [dobj["id"] for dobj in received_data_objects]

        # Verify all expected data objects are present
        expected_ids = [
            self.data_object_ids[0],  # original data_object_a
            self.data_object_ids[1],  # original data_object_b
            "nmdc:dobj-00-000006",  # data_object_b from nucleotide sequencing
            "nmdc:dobj-00-000007",  # data_object_b from nom analysis
        ]
        assert set(expected_ids) == set(received_data_object_ids)


def test_find_planned_processes(api_site_client):
    mdb = get_mongo_db()
    database_dict = json.loads(
        (REPO_ROOT_DIR / "tests" / "files" / "planned_processes.json").read_text()
    )
    for collection_name, docs in database_dict.items():
        for doc in docs:
            mdb[collection_name].replace_one({"id": doc["id"]}, doc, upsert=True)

    rv = api_site_client.request(
        "GET",
        "/planned_processes",
    )
    try:
        assert rv.json()["meta"]["count"] >= 9
    finally:  # clean up
        for collection_name, docs in database_dict.items():
            mdb[collection_name].delete_one(
                {"id": {"$in": [doc["id"] for doc in docs]}}
            )


def test_find_planned_process_by_id(api_site_client):
    # Seed the database with documents that represent instances of the `PlannedProcess` class or any of its subclasses.
    mdb = get_mongo_db()
    database_dict = json.loads(
        (REPO_ROOT_DIR / "tests" / "files" / "planned_processes.json").read_text()
    )
    for collection_name, docs in database_dict.items():
        for doc in docs:
            mdb[collection_name].replace_one({"id": doc["id"]}, doc, upsert=True)

    # Also, include a document that represents a `Study` (which is not a subclass of `PlannedProcess`),
    # so we can check whether the endpoint-under-test only searches collections that we expect it to.
    my_study = {"id": "nmdc:sty-1-foobar", "type": "nmdc:Study"}
    mdb.get_collection(name="study_set").replace_one(my_study, my_study, upsert=True)

    # Test case: The `id` belongs to a document that represents an instance of
    #            the `PlannedProcess` class or one of its subclasses.
    rv = api_site_client.request(
        "GET",
        f"/planned_processes/nmdc:wfmag-11-00jn7876.1",
    )
    planned_process = rv.json()
    assert "_id" not in planned_process
    assert planned_process["id"] == "nmdc:wfmag-11-00jn7876.1"

    # Test case: The `id` does not belong to a document.
    with pytest.raises(requests.exceptions.HTTPError):
        api_site_client.request(
            "GET",
            f"/planned_processes/nmdc:wfmag-11-00jn7876.99",
        )

    # Test case: The `id` belongs to a document, but that document does not represent
    #            an instance of the `PlannedProcess` class or any of its subclasses.
    with pytest.raises(requests.exceptions.HTTPError):
        api_site_client.request(
            "GET",
            f"/planned_processes/nmdc:sty-11-00000001",
        )

    # clean up
    for collection_name, docs in database_dict.items():
        mdb[collection_name].delete_one({"id": {"$in": [doc["id"] for doc in docs]}})


def _test_run_query_find_as(client):
    mdb = get_mongo_db()
    if not mdb.biosample_set.find_one({"id": "nmdc:bsm-12-7mysck21"}):
        mdb.biosample_set.insert_one(
            json.loads(
                (
                    REPO_ROOT_DIR / "tests" / "files" / "nmdc_bsm-12-7mysck21.json"
                ).read_text()
            )
        )

    # Make sure user client works
    response = client.request(
        "POST",
        "/queries:run",
        {"find": "biosample_set", "filter": {"id": "nmdc:bsm-12-7mysck21"}},
    )
    assert response.status_code == 200
    assert "cursor" in response.json()


def test_run_query_find_as_user(api_user_client):
    _test_run_query_find_as(api_user_client)


def test_run_query_find_as_site(api_site_client):
    _test_run_query_find_as(api_site_client)


def _test_run_query_delete_as(client):
    client_id_attribute = (
        "username" if isinstance(client, RuntimeApiUserClient) else "client_id"
    )

    mdb = get_mongo_db()
    biosample_id = "nmdc:bsm-12-deleteme"

    if not mdb.biosample_set.find_one({"id": biosample_id}):
        mdb.biosample_set.insert_one({"id": biosample_id, "type": "nmdc:Biosample"})

    # Access should not work without permissions
    mdb["_runtime"].api.allow.delete_many(
        {
            "username": getattr(client, client_id_attribute),
            "action": "/queries:run(query_cmd:DeleteCommand)",
        }
    )
    with pytest.raises(requests.exceptions.HTTPError) as excinfo:
        response = client.request(
            "POST",
            "/queries:run",
            {
                "delete": "biosample_set",
                "deletes": [{"q": {"id": biosample_id}, "limit": 1}],
            },
        )
    assert excinfo.value.response.status_code == 403

    # Add persmissions to DB
    mdb["_runtime"].api.allow.insert_one(
        {
            "username": getattr(client, client_id_attribute),
            "action": "/queries:run(query_cmd:DeleteCommand)",
        }
    )
    try:
        response = client.request(
            "POST",
            "/queries:run",
            {
                "delete": "biosample_set",
                "deletes": [{"q": {"id": biosample_id}, "limit": 1}],
            },
        )
        assert response.status_code == 200
        assert response.json()["n"] == 1
    finally:
        mdb["_runtime"].api.allow.delete_one(
            {"username": getattr(client, client_id_attribute)}
        )


def test_run_query_delete_as_user(api_user_client):
    _test_run_query_delete_as(api_user_client)


def test_run_query_delete_as_site(api_site_client):
    _test_run_query_delete_as(api_site_client)


def test_run_query_update_as_user(api_user_client):
    """Submit a request to store data that does not comply with the schema."""
    mdb = get_mongo_db()
    allow_spec = {
        "username": api_user_client.username,
        "action": "/queries:run(query_cmd:DeleteCommand)",
    }
    mdb["_runtime.api.allow"].replace_one(allow_spec, allow_spec, upsert=True)
    with pytest.raises(requests.HTTPError):
        api_user_client.request(
            "POST",
            "/queries:run",
            {
                "update": "biosample_set",
                "updates": [
                    {
                        "q": {"id": "nmdc:bsm-13-amrnys72"},
                        "u": {"$set": {"associated_studies.0": 42}},
                    }
                ],
            },
        )


def test_queries_run_rejects_update_containing_replacement_document(api_user_client):
    """
    Submit a request containing an update command containing a replacement document instead
    of only operations documents. Expect that the endpoint rejects it with an error response.
    """

    mdb = get_mongo_db()
    allowances_collection = mdb.get_collection("_runtime.api.allow")
    allow_spec = {
        "username": api_user_client.username,
        "action": "/queries:run(query_cmd:DeleteCommand)",
    }
    did_insert_allowance: bool = False  # keep track of whether we'll clean it up later

    # Generate a replacement study.
    faker = Faker()
    study_a = faker.generate_studies(1, id="nmdc:sty-00-distinct")[0]

    try:
        if allowances_collection.count_documents(allow_spec) == 0:
            allowances_collection.insert_one(allow_spec)
            did_insert_allowance = True

        # Test 1: Endpoint rejects payload containing replacement documents.
        an_update_statement_containing_replacement_document = {
            "q": {"id": study_a["id"]},
            "u": study_a
        }
        with pytest.raises(requests.exceptions.HTTPError) as excinfo:
            _ = api_user_client.request(
                "POST",
                "/queries:run",
                {
                    "update": "study_set",
                    "updates": [an_update_statement_containing_replacement_document],
                },
            )
        assert excinfo.value.response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
    finally:
        if did_insert_allowance:
            allowances_collection.delete_many(allow_spec)


def test_queries_run_allows_update_of_existing_biosample(api_user_client):
    """
    Submit an update command that targets a biosample that already exists in the database.
    Expect that the endpoint performs the update, as opposed to reporting that the biosample's
    name collides with the name of a biosample already associated with the same study (i.e. with
    the name of that very biosample, as it exists in the database).
    """

    mdb = get_mongo_db()
    study_set = mdb.get_collection("study_set")
    biosample_set = mdb.get_collection("biosample_set")
    allowances_collection = mdb.get_collection("_runtime.api.allow")
    allow_spec = {
        "username": api_user_client.username,
        "action": "/queries:run(query_cmd:DeleteCommand)",
    }
    did_insert_allowance: bool = False  # keep track of whether we'll clean it up later

    # Generate a study and a biosample that is associated with that study.
    faker = Faker()
    study = faker.generate_studies(1)[0]
    biosample = faker.generate_biosamples(1, associated_studies=[study["id"]])[0]

    try:
        if allowances_collection.count_documents(allow_spec) == 0:
            allowances_collection.insert_one(allow_spec)
            did_insert_allowance = True

        # Seed the database with the study and the biosample.
        study_set.insert_one(study)
        biosample_set.insert_one(biosample)

        # Update a field—other than `name`—of the biosample.
        response = api_user_client.request(
            "POST",
            "/queries:run",
            {
                "update": "biosample_set",
                "updates": [
                    {
                        "q": {"id": biosample["id"]},
                        "u": {
                            "$set": {
                                "insdc_biosample_identifiers": [
                                    "biosample:SAMN00000000"
                                ]
                            }
                        },
                    }
                ],
            },
        )
        assert response.status_code == status.HTTP_200_OK
        assert response.json()["n"] == 1

        updated_biosample = biosample_set.find_one({"id": biosample["id"]})
        assert updated_biosample["insdc_biosample_identifiers"] == [
            "biosample:SAMN00000000"
        ]
    finally:
        study_set.delete_many({"id": study["id"]})
        biosample_set.delete_many({"id": biosample["id"]})
        if did_insert_allowance:
            allowances_collection.delete_many(allow_spec)

@pytest.mark.parametrize("collection_name", ["study_set", "organism_sample_set"])
def test_queries_run_populates_provenance_metadata(api_user_client, collection_name):
    """
    Submit a request containing an update command and confirm that the endpoint populates the
    `mod_date` field the way we expect.
    """

    mdb = get_mongo_db()
    collection = mdb.get_collection(collection_name)
    study_set = mdb.get_collection("study_set")
    allowances_collection = mdb.get_collection("_runtime.api.allow")
    allow_spec = {
        "username": api_user_client.username,
        "action": "/queries:run(query_cmd:DeleteCommand)",
    }

    # Initialize flags that we can use to keep track of what we need to clean up later.
    did_insert_allowance: bool = False
    did_insert_referenced_study: bool = False

    # Generate test documents (and a referenced study if needed for referential integrity).
    faker = Faker()
    referenced_study = None
    if collection_name == "study_set":
        doc_a, doc_b = faker.generate_studies(2)
        doc_a["id"] = "nmdc:sty-00-distinct"
        doc_b["id"] = "nmdc:sty-00-distinct2"
    elif collection_name == "organism_sample_set":
        referenced_study = faker.generate_studies(1, id="nmdc:sty-00-distinct")[0]
        doc_a, doc_b = faker.generate_organism_samples(
            2, associated_studies=[referenced_study["id"]]
        )
        doc_a["id"] = "nmdc:osm-00-distinct"
        doc_b["id"] = "nmdc:osm-00-distinct2"
    else:
        raise ValueError(f"Unsupported test collection: {collection_name}")

    try:
        if allowances_collection.count_documents(allow_spec) == 0:
            allowances_collection.insert_one(allow_spec)
            did_insert_allowance = True

        # If we generated a "referenced study" above, insert it into "study_set" now.
        if referenced_study is not None:
            assert study_set.count_documents({"id": referenced_study["id"]}) == 0
            study_set.insert_one(referenced_study)
            did_insert_referenced_study = True

        # Test 1: Confirm the endpoint populates the `provenance_metadata.mod_date` field.
        try:
            # Seed the database with a document that we can later update via the API.
            assert collection.count_documents({"id": doc_a["id"]}) == 0
            collection.insert_one(doc_a)
            assert "provenance_metadata" not in doc_a

            # Update the document via the API.
            new_description = "NEW DESCRIPTION"
            operations_document = {"$set": {"description": new_description}}
            an_update_statement = {"q": {"id": doc_a["id"]}, "u": operations_document}
            response = api_user_client.request(
                "POST",
                "/queries:run",
                {
                    "update": collection_name,
                    "updates": [an_update_statement],
                },
            )
            assert response.status_code == status.HTTP_200_OK

            # Check that the endpoint populated the `provenance_metadata.mod_date` field.
            updated_doc_a = collection.find_one({"id": doc_a["id"]})
            assert updated_doc_a is not None
            assert updated_doc_a["description"] == new_description
            assert "provenance_metadata" in updated_doc_a
            assert "mod_date" in updated_doc_a["provenance_metadata"]
            assert isinstance(updated_doc_a["provenance_metadata"]["mod_date"], str)
            assert (
                updated_doc_a["provenance_metadata"]["type"]
                == "nmdc:ProvenanceMetadata"
            )
        finally:
            collection.delete_many({"id": doc_a["id"]})

        # Test 2: Confirm the endpoint preserves the existing `provenance_metadata.add_date` value.
        try:
            # Seed the database with a document that we can later update via the API.
            original_add_date = "2020-01-01T00:00:00Z"
            doc_b["provenance_metadata"] = {
                "add_date": original_add_date,
                "type": "nmdc:ProvenanceMetadata",
            }
            assert collection.count_documents({"id": doc_b["id"]}) == 0
            collection.insert_one(doc_b)
            assert collection.count_documents({"id": doc_b["id"]}) == 1

            # Update the document via the API.
            an_update_statement = {"q": {"id": doc_b["id"]}, "u": operations_document}
            response = api_user_client.request(
                "POST",
                "/queries:run",
                {
                    "update": collection_name,
                    "updates": [an_update_statement],
                },
            )
            assert response.status_code == status.HTTP_200_OK

            # Check that the endpoint populated the `provenance_metadata.mod_date` field
            # and preserved the original `provenance_metadata.add_date` value.
            updated_doc_b = collection.find_one({"id": doc_b["id"]})
            assert updated_doc_b is not None
            assert updated_doc_b["description"] == new_description
            assert "provenance_metadata" in updated_doc_b
            assert "mod_date" in updated_doc_b["provenance_metadata"]
            assert isinstance(updated_doc_b["provenance_metadata"]["mod_date"], str)
            assert "add_date" in updated_doc_b["provenance_metadata"]
            assert (
                updated_doc_b["provenance_metadata"]["add_date"] == original_add_date
            )
            assert (
                updated_doc_b["provenance_metadata"]["type"]
                == "nmdc:ProvenanceMetadata"
            )
        finally:
            collection.delete_many({"id": doc_b["id"]})
    finally:
        if did_insert_referenced_study and referenced_study is not None:
            study_set.delete_many({"id": referenced_study["id"]})
        if did_insert_allowance:
            allowances_collection.delete_many(allow_spec)


def test_run_query_aggregate_as_user(api_user_client):
    """
    Submit a request to aggregate data without the correct permissions. Then add the permissions
    and submit the same request again, this time expecting a successful response.
    """
    mdb = get_mongo_db()
    study_set = mdb.get_collection("study_set")
    allowances_collection = mdb.get_collection("_runtime.api.allow")
    allow_spec = {
        "username": api_user_client.username,
        "action": "/queries:run(query_cmd:AggregateCommand)",
    }
    # Assert that the `study_set` collection does not already contain studies
    # like the ones we're going to generate here. Then, generate 6 studies
    # and insert them into the database.
    #
    # Note: The reason assertion is necessary is that some longstanding tests
    #       in this repostory leave "residue" in the test database after they
    #       run. See "FIXME" comments in this module for more details.
    #
    # TODO: Use test fixtures to seed/cleanup the db
    study_title = "My study"
    assert study_set.count_documents({"title": study_title}) == 0
    # assert the user does not have permissions to run aggregate queries
    assert allowances_collection.count_documents(allow_spec) == 0

    # Seed the `study_set` collection with 6 documents.
    faker = Faker()
    studies = faker.generate_studies(6, title=study_title)
    study_set.insert_many(studies)
    # Test case 1: when a user has no permission to run an aggregation query
    with pytest.raises(requests.exceptions.HTTPError) as excinfo:
        response = api_user_client.request(
            "POST",
            "/queries:run",
            {
                "aggregate": "study_set",
                "pipeline": [
                    {
                        "$match": {
                            "title": study_title,
                        },
                    },
                ],
                "cursor": {"batchSize": 5},
            },
        )
    assert excinfo.value.response.status_code == 403

    # Test case 2: give user permission to run aggregate queries
    allowances_collection.replace_one(allow_spec, allow_spec, upsert=True)
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "aggregate": "study_set",
            "pipeline": [
                {
                    "$match": {
                        "title": study_title,
                    },
                },
            ],
            "cursor": {"batchSize": 5},
        },
    )
    assert response.status_code == 200
    # 🧹 Clean up. We use the same filters as in our initial absence check (above).
    study_set.delete_many({"title": study_title})
    allowances_collection.delete_many(allow_spec)


def test_queries_run_rejects_deletions_that_would_leave_broken_references(
    api_user_client,
    fake_studies_and_biosamples_in_mdb,
):
    study_a, study_b, bsm_a, bsm_b = fake_studies_and_biosamples_in_mdb

    # Ensure the user has permission to issue "delete" commands via the `/queries:run` API endpoint.
    mdb = get_mongo_db()
    allow_spec = {
        "username": api_user_client.username,
        "action": "/queries:run(query_cmd:DeleteCommand)",
    }
    mdb["_runtime.api.allow"].replace_one(allow_spec, allow_spec, upsert=True)

    # Case 1: We cannot delete Study A because Biosample A and Study B are referencing it.
    # Reference: https://docs.pytest.org/en/6.2.x/reference.html#pytest-raises
    with pytest.raises(requests.HTTPError) as exc_info:
        api_user_client.request(
            "POST",
            "/queries:run",
            {
                "delete": "study_set",
                "deletes": [
                    {
                        "q": {"id": study_a["id"]},
                        "limit": 0,
                    }
                ],
            },
        )
    assert exc_info.value.response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    # Case 2: We cannot delete Study B because Biosample B is referencing it.
    with pytest.raises(requests.HTTPError) as exc_info:
        api_user_client.request(
            "POST",
            "/queries:run",
            {
                "delete": "study_set",
                "deletes": [
                    {
                        "q": {"id": study_b["id"]},
                        "limit": 0,
                    }
                ],
            },
        )
    assert exc_info.value.response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    # Case 3: We can delete both Biosample A and Biosample B because nothing is referencing them.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "delete": "biosample_set",
            "deletes": [
                {
                    "q": {"id": {"$in": [bsm_a["id"], bsm_b["id"]]}},
                    "limit": 0,
                }
            ],
        },
    )
    assert response.status_code == status.HTTP_200_OK
    assert response.json()["n"] == 2

    # Case 4: Now, we _can_ delete both Study A and Study B because, although Study A is still
    #         referenced by Study B, deleting them both as part of the same operation will not
    #         _leave behind_ any broken references.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "delete": "study_set",
            "deletes": [
                {
                    "q": {"id": {"$in": [study_a["id"], study_b["id"]]}},
                    "limit": 0,
                }
            ],
        },
    )
    assert response.status_code == status.HTTP_200_OK
    assert response.json()["n"] == 2


def test_queries_run_allows_ref_breaking_deletions_when_user_opts_to_allow_broken_refs(
    api_user_client,
    fake_studies_and_biosamples_in_mdb,
):
    study_a, _, _, _ = fake_studies_and_biosamples_in_mdb

    # Ensure the user has permission to issue "delete" commands via the `/queries:run` API endpoint.
    mdb = get_mongo_db()
    allow_spec = {
        "username": api_user_client.username,
        "action": "/queries:run(query_cmd:DeleteCommand)",
    }
    mdb["_runtime.api.allow"].replace_one(allow_spec, allow_spec, upsert=True)

    # Case 1: We cannot delete Study A because Biosample A and Study B are referencing it.
    # Reference: https://docs.pytest.org/en/6.2.x/reference.html#pytest-raises
    with pytest.raises(requests.HTTPError) as exc_info:
        api_user_client.request(
            "POST",
            "/queries:run",
            {
                "delete": "study_set",
                "deletes": [
                    {
                        "q": {"id": study_a["id"]},
                        "limit": 0,
                    }
                ],
            },
        )
    assert exc_info.value.response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    # Case 2: We can do it if we opt out of the referential integrity checks.
    response = api_user_client.request(
        "POST",
        "/queries:run?allow_broken_refs=true",
        {
            "delete": "study_set",
            "deletes": [
                {
                    "q": {"id": study_a["id"]},
                    "limit": 0,
                }
            ],
        },
    )
    assert response.status_code == status.HTTP_200_OK
    assert response.json()["n"] == 1


def test_queries_run_rejects_updates_that_would_leave_broken_references(
    api_user_client,
    fake_studies_and_biosamples_in_mdb,
):
    r"""
    This test focuses on the general behavior of the API _endpoint_ when the update
    would leave behind broken references. We have a different set of tests, in
    `tests/test_api/test_endpoints_lib.py`, focused on specific scenarios.
    """
    study_a, _, _, _ = fake_studies_and_biosamples_in_mdb

    # Ensure the user has permission to issue "update" commands via the `/queries:run` API endpoint.
    # Note: The same "allowance" document is used for both "update" and "delete" commands.
    mdb = get_mongo_db()
    allow_spec = {
        "username": api_user_client.username,
        "action": "/queries:run(query_cmd:DeleteCommand)",
    }
    mdb["_runtime.api.allow"].replace_one(allow_spec, allow_spec, upsert=True)

    # Confirm the endpoint doesn't allow us to introduce a reference to a nonexistent document.
    nonexistent_study_id = "nmdc:sty-00-000099"
    assert mdb.study_set.count_documents({"id": nonexistent_study_id}) == 0
    with pytest.raises(requests.HTTPError) as exc_info:
        api_user_client.request(
            "POST",
            "/queries:run",
            {
                "update": "study_set",
                "updates": [
                    {
                        "q": {"id": study_a["id"]},
                        "u": {"$set": {"part_of": [nonexistent_study_id]}},
                    }
                ],
            },
        )
    assert exc_info.value.response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
    response_body = exc_info.value.response.json()
    assert "study_set" in response_body["detail"]


def test_queries_run_allows_ref_breaking_updates_when_user_opts_to_allow_broken_refs(
    api_user_client,
    fake_studies_and_biosamples_in_mdb,
):
    study_a, _, _, _ = fake_studies_and_biosamples_in_mdb

    # Ensure the user has permission to issue "update" commands via the `/queries:run` API endpoint.
    # Note: The same "allowance" document is used for both "update" and "delete" commands.
    mdb = get_mongo_db()
    allow_spec = {
        "username": api_user_client.username,
        "action": "/queries:run(query_cmd:DeleteCommand)",
    }
    mdb["_runtime.api.allow"].replace_one(allow_spec, allow_spec, upsert=True)

    # Confirm the endpoint doesn't allow us to introduce a reference to a nonexistent document.
    nonexistent_study_id = "nmdc:sty-00-000099"
    assert mdb.study_set.count_documents({"id": nonexistent_study_id}) == 0
    with pytest.raises(requests.HTTPError) as exc_info:
        api_user_client.request(
            "POST",
            "/queries:run",
            {
                "update": "study_set",
                "updates": [
                    {
                        "q": {"id": study_a["id"]},
                        "u": {"$set": {"part_of": [nonexistent_study_id]}},
                    }
                ],
            },
        )
    assert exc_info.value.response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
    response_body = exc_info.value.response.json()
    assert "study_set" in response_body["detail"]

    # Now, confirm the endpoint allows us to introduce a reference to a nonexistent document
    # if we tell it to allow broken references.
    response = api_user_client.request(
        "POST",
        "/queries:run?allow_broken_refs=true",
        {
            "update": "study_set",
            "updates": [
                {
                    "q": {"id": study_a["id"]},
                    "u": {"$set": {"part_of": [nonexistent_study_id]}},
                }
            ],
        },
    )
    assert response.status_code == status.HTTP_200_OK


def test_find_related_resources_for_workflow_execution__returns_404_if_wfe_nonexistent(
    base_url: str,
):
    r"""
    Note: This test is focused on the case where there is no `WorkflowExecution` having the specified `id`.
    """

    workflow_execution_id = "nmdc:wfe-00-000000"  # arbitrary, made-up `id` value

    # Confirm there is no `WorkflowExecution` having that `id` value.
    # Note: This confirmation step is necessary because some old tests currently leave "residue" in the database.
    mdb = get_mongo_db()
    workflow_execution_set = mdb.get_collection("workflow_execution_set")
    assert workflow_execution_set.count_documents({"id": workflow_execution_id}) == 0

    # Confirm the endpoint response with an HTTP 404 status code.
    response = requests.request(
        "GET",
        url=f"{base_url}/workflow_executions/{workflow_execution_id}/related_resources",
    )
    assert response.status_code == 404


def test_find_related_resources_for_workflow_execution__returns_related_resources(
    base_url: str,
):
    # Generate interrelated documents.
    faker = Faker()
    study_a, study_b = faker.generate_studies(2)  # only one is related
    biosample_a, biosample_b = faker.generate_biosamples(
        2, associated_studies=[study_a["id"]]
    )  # both are related
    data_generation = faker.generate_nucleotide_sequencings(
        1,
        associated_studies=[study_a["id"]],
        has_input=[biosample_a["id"], biosample_b["id"]],
    )[0]
    data_object = faker.generate_data_objects(
        1, was_generated_by=data_generation["id"]
    )[0]
    workflow_execution = faker.generate_metagenome_annotations(
        1, was_informed_by=[data_generation["id"]], has_input=[data_object["id"]]
    )[0]

    # Confirm documents having the above-generated IDs don't already exist in the database.
    # Note: This absence check is necessary because some old tests currently leave "residue" in the database.
    mdb = get_mongo_db()
    study_set = mdb.get_collection("study_set")
    biosample_set = mdb.get_collection("biosample_set")
    data_generation_set = mdb.get_collection("data_generation_set")
    data_object_set = mdb.get_collection("data_object_set")
    workflow_execution_set = mdb.get_collection("workflow_execution_set")
    assert (
        study_set.count_documents({"id": {"$in": [study_a["id"], study_b["id"]]}}) == 0
    )
    assert (
        biosample_set.count_documents(
            {"id": {"$in": [biosample_a["id"], biosample_b["id"]]}}
        )
        == 0
    )
    assert data_generation_set.count_documents({"id": data_generation["id"]}) == 0
    assert data_object_set.count_documents({"id": data_object["id"]}) == 0
    assert workflow_execution_set.count_documents({"id": workflow_execution["id"]}) == 0

    # Insert the documents.
    study_set.insert_many([study_a, study_b])
    biosample_set.insert_many([biosample_a, biosample_b])
    data_generation_set.insert_one(data_generation)
    data_object_set.insert_one(data_object)
    workflow_execution_set.insert_one(workflow_execution)

    # Since we know the API endpoint depends upon the "alldocs" cache (collection),
    # refresh that cache since we just now updated the source of truth collections.
    ensure_alldocs_collection_has_been_materialized(force_refresh_of_alldocs=True)

    # Submit the API request and verify the response payload contains what we expect.
    response = requests.request(
        "GET",
        url=f"{base_url}/workflow_executions/{workflow_execution['id']}/related_resources",
    )
    assert response.status_code == 200
    response_payload = response.json()
    assert response_payload["workflow_execution_id"] == workflow_execution["id"]
    assert response_payload["workflow_execution"] == strip_oid(workflow_execution)
    assert len(response_payload["data_objects"]) == 1
    assert response_payload["data_objects"][0]["id"] == data_object["id"]
    assert len(response_payload["related_workflow_executions"]) == 0
    assert len(response_payload["biosamples"]) == 2
    returned_biosample_ids = [b["id"] for b in response_payload["biosamples"]]
    assert set(returned_biosample_ids) == {
        biosample_a["id"],
        biosample_b["id"],
    }  # each id is present
    assert len(response_payload["studies"]) == 1  # only one study is related
    assert response_payload["studies"][0]["id"] == study_a["id"]  # not study_b

    # 🧹 Clean up. We use the same filters as in our initial absence check (above).
    study_set.delete_many({"id": {"$in": [study_a["id"], study_b["id"]]}})
    biosample_set.delete_many({"id": {"$in": [biosample_a["id"], biosample_b["id"]]}})
    data_generation_set.delete_many({"id": data_generation["id"]})
    data_object_set.delete_many({"id": data_object["id"]})
    workflow_execution_set.delete_many({"id": workflow_execution["id"]})


def test_find_related_resources_for_workflow_execution__returns_related_workflow_executions(
    base_url: str,
):
    """
    Note: This test is focused on the case where there _is_ a `WorkflowExecution` related to the one whose `id` is in the request URL.
          The related `WorkflowExecution` is part of the same `has_input` / `has_output` provenance chain as the specified one.
    """
    # Generate interrelated documents.
    faker = Faker()
    study_a = faker.generate_studies(1)[0]
    biosample_a = faker.generate_biosamples(1, associated_studies=[study_a["id"]])[0]
    data_generation_a = faker.generate_nucleotide_sequencings(
        1, associated_studies=[study_a["id"]], has_input=[biosample_a["id"]]
    )[0]
    data_object_a = faker.generate_data_objects(
        1, was_generated_by=data_generation_a["id"]
    )[0]
    workflow_execution_a = faker.generate_metagenome_annotations(
        1, was_informed_by=[data_generation_a["id"]], has_input=[data_object_a["id"]]
    )[0]

    # Create a second `WorkflowExecution` that is related to the first one.
    data_object_b = faker.generate_data_objects(
        1, was_generated_by=data_generation_a["id"]
    )[0]
    workflow_execution_b = faker.generate_metagenome_annotations(
        1,
        was_informed_by=[data_generation_a["id"]],
        has_input=[data_object_b["id"]],
    )[0]

    # Confirm documents having the above-generated IDs don't already exist in the database.
    # Note: This absence check is necessary because some old tests currently leave "residue" in the database.
    mdb = get_mongo_db()
    study_set = mdb.get_collection("study_set")
    biosample_set = mdb.get_collection("biosample_set")
    data_generation_set = mdb.get_collection("data_generation_set")
    data_object_set = mdb.get_collection("data_object_set")
    workflow_execution_set = mdb.get_collection("workflow_execution_set")
    assert study_set.count_documents({"id": study_a["id"]}) == 0
    assert biosample_set.count_documents({"id": biosample_a["id"]}) == 0
    assert (
        data_generation_set.count_documents({"id": {"$in": [data_generation_a["id"]]}})
        == 0
    )
    assert (
        data_object_set.count_documents(
            {"id": {"$in": [data_object_a["id"], data_object_b["id"]]}}
        )
        == 0
    )
    assert (
        workflow_execution_set.count_documents(
            {"id": {"$in": [workflow_execution_a["id"], workflow_execution_b["id"]]}}
        )
        == 0
    )

    # Insert the documents.
    study_set.insert_one(study_a)
    biosample_set.insert_one(biosample_a)
    data_generation_set.insert_many([data_generation_a])
    data_object_set.insert_many([data_object_a, data_object_b])
    workflow_execution_set.insert_many([workflow_execution_a, workflow_execution_b])

    # Since we know the API endpoint depends upon the "alldocs" cache (collection),
    # refresh that cache since we just now updated the source of truth collections.
    ensure_alldocs_collection_has_been_materialized(force_refresh_of_alldocs=True)

    # Submit the API request and verify the response payload contains what we expect.
    response = requests.request(
        "GET",
        url=f"{base_url}/workflow_executions/{workflow_execution_a['id']}/related_resources",
    )
    assert response.status_code == 200
    response_payload = response.json()
    assert response_payload["workflow_execution_id"] == workflow_execution_a["id"]
    assert response_payload["workflow_execution"] == strip_oid(workflow_execution_a)
    assert len(response_payload["data_objects"]) == 2
    returned_data_object_ids = [do["id"] for do in response_payload["data_objects"]]
    assert set(returned_data_object_ids) == {
        data_object_a["id"],
        data_object_b["id"],
    }  # each id is present
    assert len(response_payload["related_workflow_executions"]) == 1
    assert (
        response_payload["related_workflow_executions"][0]["id"]
        == workflow_execution_b["id"]
    )
    assert len(response_payload["biosamples"]) == 1
    assert response_payload["biosamples"][0]["id"] == biosample_a["id"]
    assert len(response_payload["studies"]) == 1
    assert response_payload["studies"][0]["id"] == study_a["id"]

    # 🧹 Clean up. We use the same filters as in our initial absence check (above).
    study_set.delete_one({"id": study_a["id"]})
    biosample_set.delete_one({"id": biosample_a["id"]})
    data_generation_set.delete_many({"id": {"$in": [data_generation_a["id"]]}})
    data_object_set.delete_many(
        {"id": {"$in": [data_object_a["id"], data_object_b["id"]]}}
    )
    workflow_execution_set.delete_many(
        {"id": {"$in": [workflow_execution_a["id"], workflow_execution_b["id"]]}}
    )


def test_find_related_resources_when_wfe_is_informed_by_multiple_data_generations(
    api_user_client,
):
    r"""
    This test is focused on the case where the specified `WorkflowExecution` is
    informed by multiple `DataGeneration`s, each having a `Biosample` as input
    that the other `DataGeneration` does not have as input. We want to ensure
    the endpoint returns all of those `Biosamples`.

    Here is a Mermaid graph/flowchart showing the documents that this test inserts into
    the database, and the relationships between those documents.
    Reference: https://mermaid.js.org/syntax/flowchart.html
    ```mermaid
    graph BT
        biosample_a --> |associated_studies| study
        biosample_b --> |associated_studies| study
        data_generation_a --> |associated_studies| study
        data_generation_b --> |associated_studies| study
        data_generation_a --> |has_input| biosample_a
        data_generation_b --> |has_input| biosample_b
        data_generation_a --> |has_output| data_object_a
        data_generation_b --> |has_output| data_object_b
        workflow_execution --> |has_input| data_object_a
        workflow_execution --> |has_input| data_object_b
        workflow_execution --> |was_informed_by| data_generation_a
        workflow_execution --> |was_informed_by| data_generation_b
    ```
    """
    # Generate interrelated documents.
    faker = Faker()
    study = faker.generate_studies(1)[0]
    biosamples = faker.generate_biosamples(2, associated_studies=[study["id"]])
    biosample_a, biosample_b = biosamples
    data_objects = faker.generate_data_objects(2)
    data_object_a, data_object_b = data_objects
    data_generation_a = faker.generate_nucleotide_sequencings(
        1,
        associated_studies=[study["id"]],
        has_input=[biosample_a["id"]],
        has_output=[data_object_a["id"]],
    )[0]
    data_generation_b = faker.generate_nucleotide_sequencings(
        1,
        associated_studies=[study["id"]],
        has_input=[biosample_b["id"]],
        has_output=[data_object_b["id"]],
    )[0]
    workflow_execution = faker.generate_metagenome_annotations(
        1,
        was_informed_by=[
            data_generation_a["id"],
            data_generation_b["id"],
            data_generation_b["id"],
        ],
        has_input=[data_object_a["id"], data_object_b["id"]],
    )[0]

    # Confirm documents having the above-generated IDs don't already exist in the database.
    assert get_mongo_db().study_set.count_documents({"id": study["id"]}) == 0
    assert (
        get_mongo_db().biosample_set.count_documents(
            {"id": {"$in": [biosample_a["id"], biosample_b["id"]]}}
        )
        == 0
    )
    assert (
        get_mongo_db().data_object_set.count_documents(
            {"id": {"$in": [data_object_a["id"], data_object_b["id"]]}}
        )
        == 0
    )
    assert (
        get_mongo_db().data_generation_set.count_documents(
            {"id": {"$in": [data_generation_a["id"], data_generation_b["id"]]}}
        )
        == 0
    )
    assert (
        get_mongo_db().workflow_execution_set.count_documents(
            {"id": workflow_execution["id"]}
        )
        == 0
    )

    # Insert the documents.
    mdb = get_mongo_db()
    study_set = mdb.get_collection("study_set")
    biosample_set = mdb.get_collection("biosample_set")
    data_object_set = mdb.get_collection("data_object_set")
    data_generation_set = mdb.get_collection("data_generation_set")
    workflow_execution_set = mdb.get_collection("workflow_execution_set")
    study_set.insert_many([study])
    biosample_set.insert_many([biosample_a, biosample_b])
    data_object_set.insert_many([data_object_a, data_object_b])
    data_generation_set.insert_many([data_generation_a, data_generation_b])
    workflow_execution_set.insert_one(workflow_execution)

    # Since we know the API endpoint depends upon the "alldocs" cache (collection),
    # refresh that cache since we just now updated the source of truth collections.
    ensure_alldocs_collection_has_been_materialized(force_refresh_of_alldocs=True)

    # Submit the API request.
    response = api_user_client.request(
        "GET",
        f"/workflow_executions/{workflow_execution['id']}/related_resources",
    )
    assert response.status_code == 200

    # Verify the response payload contains all the `Biosample`s that are related to
    # the `WorkflowExecution`, through _any_ of the `DataGeneration`s that the
    # `WorkflowExecution` was informed by.
    response_payload = response.json()
    assert len(response_payload["biosamples"]) == 2
    returned_biosample_ids = [b["id"] for b in response_payload["biosamples"]]
    assert set(returned_biosample_ids) == {biosample_a["id"], biosample_b["id"]}

    # Clean up.
    study_set.delete_many({"id": study["id"]})
    biosample_set.delete_many({"id": {"$in": [biosample_a["id"], biosample_b["id"]]}})
    data_object_set.delete_many(
        {"id": {"$in": [data_object_a["id"], data_object_b["id"]]}}
    )
    data_generation_set.delete_many(
        {"id": {"$in": [data_generation_a["id"], data_generation_b["id"]]}}
    )
    workflow_execution_set.delete_one({"id": workflow_execution["id"]})


def test_run_query_find__first_batch_and_its_cursor_id(api_user_client):
    r"""
    Note: In this test, we seed the database, then we use the "find" command to fetch a single
          batch of results with a few different batch sizes. For each fetch, we assert that
          the items and `cursor.id` are what we expect.
    """

    mdb = get_mongo_db()
    study_set = mdb.get_collection("study_set")

    # Assert that the `study_set` collection does not already contain studies
    # like the ones we're going to generate here. Then, generate 6 studies
    # and insert them into the database.
    #
    # Note: The reason assertion is necessary is that some longstanding tests
    #       in this repostory leave "residue" in the test database after they
    #       run. The reason we do not just empty out the collections here is
    #       that some other longstanding tests in this repository rely on that
    #       "residue" (i.e. leftover documents) being there. This coupling
    #       between tests has made maintaining this repository's test suite
    #       difficult for some contributors. Rather than address the root cause
    #       right now, we will add the following TODO/FIXME comment about it.
    #
    # FIXME: Update tests that leave residue in the database to not do so, and
    #        update the "dependent" tests accordingly. Or, (preferrably)
    #        implement a database test fixture that always provides a "clean"
    #        (i.e. re-initialized) database to each test that uses the fixture.
    #        This could be scoped to the test function or to the test module,
    #        the latter being an option for people that _do_ want specific
    #        tests to be coupled to one another. This test fixture approach
    #        would also accommodate tests that abort prematurely due to
    #        failure and are, as a result, unable to run their "clean up" code.
    #
    study_title = "My study"
    nonexistent_study_title = "Nonexistent study"
    assert study_set.count_documents({"title": study_title}) == 0
    assert study_set.count_documents({"title": nonexistent_study_title}) == 0

    # Seed the `study_set` collection with 6 documents.
    faker = Faker()
    studies = faker.generate_studies(6, title=study_title)
    study_set.insert_many(studies)

    # Test case 1: When the first batch is empty, its `cursor.id` is null.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "find": "study_set",
            "filter": {"title": nonexistent_study_title},
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 0
    assert cursor["id"] is None

    # Test case 2: When the first batch is partially full, its `cursor.id` is null.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "find": "study_set",
            "filter": {"title": study_title},
            "batchSize": 10,
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 6
    assert cursor["id"] is None

    # Test case 3: When the first batch is full (matching the total), its `cursor.id` is not null.
    #              Even though the next batch would be empty, the endpoint doesn't "know" that
    #              ahead of time and, so, will return a non-null `cursor.id` value. This is a
    #              limitation of the endpoint's pagination implementation.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "find": "study_set",
            "filter": {"title": study_title},
            "batchSize": 6,
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 6
    assert isinstance(cursor["id"], str)

    # Test case 4: When the first batch is full (smaller than total), its `cursor.id` is not null.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "find": "study_set",
            "filter": {"title": study_title},
            "batchSize": 5,
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 5
    assert isinstance(cursor["id"], str)

    # 🧹 Clean up / "Leave no trace" / "Pack it in, pack it out".
    study_set.delete_many({"title": study_title})


def test_run_query_find__second_batch_and_its_cursor_id(api_user_client):
    r"""
    Note: In this test, we seed the database, then we use the "find" command to fetch a two
          batches of results with a few different batch sizes. For each fetch, we assert that
          the items and `cursor.id` are what we expect.
    """

    mdb = get_mongo_db()
    study_set = mdb.get_collection("study_set")

    # Assert that the `study_set` collection does not already contain studies
    # like the ones we're going to generate here. Then, generate 6 studies
    # and insert them into the database.
    #
    # Note: The reason assertion is necessary is that some longstanding tests
    #       in this repostory leave "residue" in the test database after they
    #       run. See "FIXME" comments in this module for more details.
    #
    study_title = "My study"
    assert study_set.count_documents({"title": study_title}) == 0

    # Seed the `study_set` collection with 6 documents.
    faker = Faker()
    studies = faker.generate_studies(6, title=study_title)
    study_set.insert_many(studies)

    # Test case 1: When the second batch is empty, its `cursor.id` is null.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "find": "study_set",
            "filter": {"title": study_title},
            "batchSize": 6,
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 6
    assert isinstance(cursor["id"], str)
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "getMore": cursor["id"],
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 0
    assert cursor["id"] is None

    # Test case 2: When the second batch is partially full, its `cursor.id` is null.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "find": "study_set",
            "filter": {"title": study_title},
            "batchSize": 5,
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 5
    assert isinstance(cursor["id"], str)
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "getMore": cursor["id"],
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 1
    assert cursor["id"] is None

    # Test case 3: When the second batch is full (and includes the final item), its `cursor.id` is not null.
    #              Even though the next batch would be empty, the endpoint doesn't "know" that
    #              ahead of time and, so, will return a non-null `cursor.id` value. This is a
    #              limitation of the endpoint's pagination implementation.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "find": "study_set",
            "filter": {"title": study_title},
            "batchSize": 3,
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 3
    assert isinstance(cursor["id"], str)
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "getMore": cursor["id"],
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 3
    assert isinstance(cursor["id"], str)

    # Test case 4: When the second batch is full (and does not include the final item), its `cursor.id` is not null.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "find": "study_set",
            "filter": {"title": study_title},
            "batchSize": 2,
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 2
    assert isinstance(cursor["id"], str)
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "getMore": cursor["id"],
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 2
    assert isinstance(cursor["id"], str)

    # 🧹 Clean up.
    study_set.delete_many({"title": study_title})


def test_run_query_find__three_batches_and_their_items(api_user_client):
    r"""
    Note: In this test, we fetch the results across 3 batches and verify
          the items are what we expect.
    """

    mdb = get_mongo_db()
    study_set = mdb.get_collection("study_set")

    # Assert that the `study_set` collection does not already contain studies
    # like the ones we're going to generate here. Then, generate 6 studies
    # and insert them into the database.
    #
    # Note: The reason assertion is necessary is that some longstanding tests
    #       in this repostory leave "residue" in the test database after they
    #       run. See "FIXME" comments in this module for more details.
    #
    study_title = "My study"
    assert study_set.count_documents({"title": study_title}) == 0

    # Seed the `study_set` collection with 10 documents.
    faker = Faker()
    studies = faker.generate_studies(10, title=study_title)
    study_set.insert_many(studies)

    # Fetch the first batch.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "find": "study_set",
            "filter": {"title": study_title},
            "batchSize": 4,
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    items_in_batch_1: list = cursor["batch"]
    assert len(items_in_batch_1) == 4
    assert isinstance(cursor["id"], str)

    # Fetch the second batch.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "getMore": cursor["id"],
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    items_in_batch_2: list = cursor["batch"]
    assert len(items_in_batch_2) == 4
    assert isinstance(cursor["id"], str)

    # Fetch the third batch.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "getMore": cursor["id"],
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    items_in_batch_3: list = cursor["batch"]
    assert len(items_in_batch_3) == 2
    assert cursor["id"] is None

    # Confirm the documents in each batches are unique from one another.
    # Note: We'll use the documents' `id` values to determine that.
    ids_in_batch_1 = [item["id"] for item in items_in_batch_1]
    ids_in_batch_2 = [item["id"] for item in items_in_batch_2]
    ids_in_batch_3 = [item["id"] for item in items_in_batch_3]
    assert len(set(ids_in_batch_1).intersection(set(ids_in_batch_2))) == 0
    assert len(set(ids_in_batch_1).intersection(set(ids_in_batch_3))) == 0
    assert len(set(ids_in_batch_2).intersection(set(ids_in_batch_3))) == 0

    # Confirm each of the `id`s of the studies we seeded the database with,
    # exist in the studies we received from the API.
    seeded_study_ids = [study["id"] for study in studies]
    assert set(ids_in_batch_1 + ids_in_batch_2 + ids_in_batch_3) == set(
        seeded_study_ids
    )

    # 🧹 Clean up.
    study_set.delete_many({"title": study_title})


def test_run_query_aggregate__first_batch_and_its_cursor_id(api_user_client):
    r"""
    Note: In this test, we seed the database, then we use the "aggregate" command to fetch a single
          batch of results with a few different batch sizes. For each fetch, we assert that
          the items and `cursor.id` are what we expect.
    """

    mdb = get_mongo_db()
    study_set = mdb.get_collection("study_set")

    # Assert that the `study_set` collection does not already contain studies
    # like the ones we're going to generate here. Then, generate 6 studies
    # and insert them into the database.
    #
    # Note: The reason assertion is necessary is that some longstanding tests
    #       in this repostory leave "residue" in the test database after they
    #       run. See "FIXME" comments in this module for more details.
    #
    study_title = "My study"
    nonexistent_study_title = "Nonexistent study"
    assert study_set.count_documents({"title": study_title}) == 0
    assert study_set.count_documents({"title": nonexistent_study_title}) == 0

    # Seed the `study_set` collection with 6 documents.
    faker = Faker()
    studies = faker.generate_studies(6, title=study_title)
    study_set.insert_many(studies)

    # give user permission to run aggregate queries
    allow_spec = {
        "username": api_user_client.username,
        "action": "/queries:run(query_cmd:AggregateCommand)",
    }
    mdb["_runtime.api.allow"].replace_one(allow_spec, allow_spec, upsert=True)
    # Test case 1: When the first batch is empty, its `cursor.id` is null.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "aggregate": "study_set",
            "pipeline": [
                {
                    "$match": {
                        "title": nonexistent_study_title,
                    },
                },
            ],
            "cursor": {"batchSize": 5},
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 0
    assert cursor["id"] is None

    # Test case 2: When the first batch is partially full, its `cursor.id` is null.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "aggregate": "study_set",
            "pipeline": [
                {
                    "$match": {
                        "title": study_title,
                    },
                },
            ],
            "cursor": {"batchSize": 10},
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 6
    assert cursor["id"] is None

    # Test case 3: When the first batch is full (matching the total), its `cursor.id` is not null.
    #              Even though the next batch would be empty, the endpoint doesn't "know" that
    #              ahead of time and, so, will return a non-null `cursor.id` value. This is a
    #              limitation of the endpoint's pagination implementation.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "aggregate": "study_set",
            "pipeline": [
                {
                    "$match": {
                        "title": study_title,
                    },
                },
            ],
            "cursor": {"batchSize": 6},
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 6
    assert isinstance(cursor["id"], str)

    # Test case 4: When the first batch is full (smaller than total), its `cursor.id` is not null.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "aggregate": "study_set",
            "pipeline": [
                {
                    "$match": {
                        "title": study_title,
                    },
                },
            ],
            "cursor": {"batchSize": 5},
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 5
    assert isinstance(cursor["id"], str)

    # 🧹 Clean up.
    study_set.delete_many({"title": study_title})


def test_run_query_aggregate__second_batch_and_its_cursor_id(api_user_client):
    r"""
    Note: In this test, we seed the database, then we use the "aggregate" command to fetch a two
          batches of results with a few different batch sizes. For each fetch, we assert that
          the items and `cursor.id` are what we expect.
    """

    mdb = get_mongo_db()
    study_set = mdb.get_collection("study_set")

    # Assert that the `study_set` collection does not already contain studies
    # like the ones we're going to generate here. Then, generate 6 studies
    # and insert them into the database.
    #
    # Note: The reason assertion is necessary is that some longstanding tests
    #       in this repostory leave "residue" in the test database after they
    #       run. See "FIXME" comments in this module for more details.
    #
    study_title = "My study"
    assert study_set.count_documents({"title": study_title}) == 0

    # Seed the `study_set` collection with 6 documents.
    faker = Faker()
    studies = faker.generate_studies(6, title=study_title)
    study_set.insert_many(studies)

    # give user permission to run aggregate queries
    allow_spec = {
        "username": api_user_client.username,
        "action": "/queries:run(query_cmd:AggregateCommand)",
    }
    mdb["_runtime.api.allow"].replace_one(allow_spec, allow_spec, upsert=True)
    # Test case 1: When the second batch is empty, its `cursor.id` is null.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "aggregate": "study_set",
            "pipeline": [
                {
                    "$match": {
                        "title": study_title,
                    },
                },
            ],
            "cursor": {"batchSize": 6},
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 6
    assert isinstance(cursor["id"], str)
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "getMore": cursor["id"],
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 0
    assert cursor["id"] is None

    # Test case 2: When the second batch is partially full, its `cursor.id` is null.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "aggregate": "study_set",
            "pipeline": [
                {
                    "$match": {
                        "title": study_title,
                    },
                },
            ],
            "cursor": {"batchSize": 5},
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 5
    assert isinstance(cursor["id"], str)
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "getMore": cursor["id"],
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 1
    assert cursor["id"] is None

    # Test case 3: When the second batch is full (and includes the final item), its `cursor.id` is not null.
    #              Even though the next batch would be empty, the endpoint doesn't "know" that
    #              ahead of time and, so, will return a non-null `cursor.id` value. This is a
    #              limitation of the endpoint's pagination implementation.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "aggregate": "study_set",
            "pipeline": [
                {
                    "$match": {
                        "title": study_title,
                    },
                },
            ],
            "cursor": {"batchSize": 3},
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 3
    assert isinstance(cursor["id"], str)
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "getMore": cursor["id"],
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 3
    assert isinstance(cursor["id"], str)

    # Test case 4: When the second batch is full (and does not include the final item), its `cursor.id` is not null.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "aggregate": "study_set",
            "pipeline": [
                {
                    "$match": {
                        "title": study_title,
                    },
                },
            ],
            "cursor": {"batchSize": 2},
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 2
    assert isinstance(cursor["id"], str)
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "getMore": cursor["id"],
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 2
    assert isinstance(cursor["id"], str)

    # 🧹 Clean up.
    study_set.delete_many({"title": study_title})


def test_run_query_aggregate__three_batches_and_their_items(api_user_client):
    r"""
    Note: In this test, we use a more complex aggregation pipeline, where we "join"
          studies and biosamples. We fetch the results across 3 batches and verify
          the items and `cursor.id` values are what we expect.
    """

    mdb = get_mongo_db()
    study_set = mdb.get_collection("study_set")
    biosample_set = mdb.get_collection("biosample_set")

    # Assert that the `study_set` and `biosample_set` collections do not already
    # contain studies and biosamples like the ones we're going to generate here.
    # Then, generate 1 study and 10 biosamples and insert them into the database.
    #
    # Note: The reason assertion is necessary is that some longstanding tests
    #       in this repostory leave "residue" in the test database after they
    #       run. See "FIXME" comments in this module for more details.
    #
    study_id = "nmdc:sty-00-000001"
    biosample_samp_name = "Sample for testing"
    assert study_set.count_documents({"id": study_id}) == 0
    assert biosample_set.count_documents({"samp_name": biosample_samp_name}) == 0

    # Seed the `study_set` collection with 1 document and the `biosample_set`
    # collection with 10 documents that are associated with that `study_set`
    # document.
    faker = Faker()
    studies = faker.generate_studies(1, id=study_id)
    biosamples = faker.generate_biosamples(
        10, associated_studies=[study_id], samp_name=biosample_samp_name
    )
    study_set.insert_many(studies)
    biosample_set.insert_many(biosamples)

    # give user permission to run aggregate queries
    allow_spec = {
        "username": api_user_client.username,
        "action": "/queries:run(query_cmd:AggregateCommand)",
    }
    mdb["_runtime.api.allow"].replace_one(allow_spec, allow_spec, upsert=True)
    # Fetch the first batch of biosamples associated with the study.
    #
    # References:
    # - https://www.mongodb.com/docs/manual/reference/operator/aggregation/lookup/
    # - https://www.mongodb.com/docs/manual/reference/operator/aggregation/unwind/
    # - https://www.mongodb.com/docs/manual/reference/operator/aggregation/replaceRoot/
    #
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "aggregate": "study_set",
            "pipeline": [
                # Match the study we want to find biosamples for.
                {
                    "$match": {
                        "id": study_id,
                    },
                },
                # Join the `biosample_set` collection with the `study_set`
                # collection.
                {
                    "$lookup": {
                        "from": "biosample_set",
                        "localField": "id",
                        "foreignField": "associated_studies",
                        "as": "biosamples",
                    }
                },
                # Use `$unwind` followed by `$replaceRoot` to make the
                # biosamples be the top-level items in the pipeline's output.
                {
                    "$unwind": "$biosamples",
                },
                {
                    "$replaceRoot": {
                        "newRoot": "$biosamples",
                    },
                },
            ],
            "cursor": {"batchSize": 5},
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    items_in_batch_1: list = cursor["batch"]
    assert len(items_in_batch_1) == 5
    assert isinstance(cursor["id"], str)

    # Fetch the second batch of biosamples associated with the study.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "getMore": cursor["id"],
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    items_in_batch_2: list = cursor["batch"]
    assert len(items_in_batch_2) == 5
    assert isinstance(cursor["id"], str)

    # Fetch the third batch of biosamples associated with the study.
    # Note: This is an empty batch.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "getMore": cursor["id"],
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    items_in_batch_3: list = cursor["batch"]
    assert len(items_in_batch_3) == 0  # empty batch
    assert cursor["id"] is None  # i.e., there are no more batches to fetch

    # Confirm the documents in each batches are unique from one another.
    # Note: We'll use the documents' `id` values to determine that.
    ids_in_batch_1 = [item["id"] for item in items_in_batch_1]
    ids_in_batch_2 = [item["id"] for item in items_in_batch_2]
    ids_in_batch_3 = [item["id"] for item in items_in_batch_3]
    assert len(set(ids_in_batch_1).intersection(set(ids_in_batch_2))) == 0
    assert len(set(ids_in_batch_1).intersection(set(ids_in_batch_3))) == 0
    assert len(set(ids_in_batch_2).intersection(set(ids_in_batch_3))) == 0

    # Confirm each of the `id`s of the biosamples we seeded the database with,
    # exist in the biosamples we received from the API.
    seeded_biosample_ids = [biosample["id"] for biosample in biosamples]
    assert set(ids_in_batch_1 + ids_in_batch_2 + ids_in_batch_3) == set(
        seeded_biosample_ids
    )

    # 🧹 Clean up.
    study_set.delete_many({"id": study_id})
    biosample_set.delete_many({"samp_name": biosample_samp_name})


def test_run_query_aggregate__cursor_id_is_null_when_any_document_lacks_underscore_id_field(
    api_user_client,
):
    r"""
    Note: This test is focused on the scenario where the documents produced by
          the output stage of an aggregation pipeline do not have an `_id` field.
    """

    mdb = get_mongo_db()
    study_set = mdb.get_collection("study_set")

    # Assert that the `study_set` collection does not already contain studies
    # like the ones we're going to generate here. Then, generate 6 studies
    # and insert them into the database.
    #
    # Note: The reason assertion is necessary is that some longstanding tests
    #       in this repostory leave "residue" in the test database after they
    #       run. See "FIXME" comments in this module for more details.
    #
    study_title = "My study"
    assert study_set.count_documents({"title": study_title}) == 0

    # Seed the `study_set` collection with 6 documents.
    faker = Faker()
    studies = faker.generate_studies(6, title=study_title)
    study_set.insert_many(studies)

    # give user permission to run aggregate queries
    allow_spec = {
        "username": api_user_client.username,
        "action": "/queries:run(query_cmd:AggregateCommand)",
    }
    mdb["_runtime.api.allow"].replace_one(allow_spec, allow_spec, upsert=True)
    # Fetch the first batch of 5 and confirm the `cursor.id` is null,
    # even though we didn't receive all 6 items.
    response = api_user_client.request(
        "POST",
        "/queries:run",
        {
            "aggregate": "study_set",
            "pipeline": [
                # Only get the 6 studies we inserted above.
                {
                    "$match": {
                        "title": study_title,
                    },
                },
                # In the final stage of the pipeline, we remove the `_id` field,
                # upon which the pagination algorithm relies.
                {
                    "$unset": "_id",
                },
            ],
            "cursor": {"batchSize": 5},  # less than the number of studies
        },
    )
    assert response.status_code == 200
    cursor = response.json()["cursor"]
    assert len(cursor["batch"]) == 5  # the client only gets the first batch
    assert cursor["id"] is None  # the client is not given an opportunity to paginate

    # 🧹 Clean up.
    study_set.delete_many({"title": study_title})


def test_release_job(api_site_client):
    """Test releasing a single job via the `POST /jobs/{job_id}:release` endpoint."""

    mdb = get_mongo_db()
    test_job_id = mdb.jobs.find_one({"workflow.id": "test"})["id"]
    # claim the test job
    api_site_client.request(
        "POST",
        f"/jobs/{test_job_id}:claim",
    )
    # release the test job
    rv = api_site_client.request(
        "POST",
        f"/jobs/{test_job_id}:release",
    )
    # assert that all claims by this site are cancelled.
    assert all(
        claim["cancelled"]
        for claim in rv.json()["claims"]
        if claim["site_id"] == api_site_client.site_id
    )


@pytest.fixture
def db_having_jobs():
    """Pytest fixture that yields a database in which jobs exist."""

    db = get_mongo_db()
    jobs_collection = db.get_collection("jobs")

    # Create jobs and insert them into the database.
    faker = Faker()
    jobs = faker.generate_jobs(3)
    job_ids = [job["id"] for job in jobs]
    jobs_collection.insert_many(jobs)

    yield db, job_ids

    # Clean up.
    jobs_collection.delete_many({"id": {"$in": job_ids}})


def test_release_jobs(api_site_client, db_having_jobs):
    """Test releasing multiple jobs via the `POST /jobs/release` endpoint."""

    _, job_ids = db_having_jobs  # concise alias

    # Claim the jobs so we can, later, confirm this site client's site's claims have been cancelled.
    for job_id in job_ids:
        api_site_client.request(
            "POST",
            f"/jobs/{job_id}:claim",
        )

    # Submit a request to release all of the jobs.
    response = api_site_client.request(
        "POST",
        "/jobs/release",
        {
            "job_ids": job_ids,
        },
    )

    # Confirm that the jobs were released.
    response_body = response.json()
    assert len(response_body) == len(job_ids)
    for released_job in response_body:
        # Confirm that this site client's site's claims have been cancelled.
        assert all(
            claim["cancelled"] is True
            for claim in released_job["claims"]
            if claim["site_id"] == api_site_client.site_id
        )


def test_release_jobs_skips_redundant_ids(api_site_client, db_having_jobs):
    db, job_ids = db_having_jobs  # concise alias

    assert len(set(job_ids)) == len(job_ids)  # confirm the original IDs are all distinct

    # Include a second occurrence of one of the IDs.
    redundant_job_id = job_ids[0]
    
    # Submit a request to release those jobs.
    response = api_site_client.request(
        "POST",
        "/jobs/release",
        {
            "job_ids": [redundant_job_id] + job_ids,
        },
    )

    # Confirm that the number of released jobs in the response matches
    # the number of _distinct_ job IDs in the request.
    released_jobs = response.json()
    assert len(released_jobs) == len(job_ids)


def test_release_jobs_skips_non_existent_job(api_site_client, db_having_jobs):
    db, job_ids = db_having_jobs  # concise alias

    # Generate an ID of a job that doesn't exist.
    id_of_nonexistent_job = "nmdc:job-xx-foobar"
    assert id_of_nonexistent_job not in job_ids
    assert db.get_collection("jobs").count_documents({"id": id_of_nonexistent_job}, limit=1) == 0

    # Submit a request to release that nonexistent job plus the existing ones.
    response = api_site_client.request(
        "POST",
        "/jobs/release",
        {
            "job_ids": [id_of_nonexistent_job] + job_ids,
        },
    )

    # Confirm that the _existing_ jobs were still released, even though the request included
    # the ID of a nonexistent one.
    released_jobs = response.json()
    assert set([released_job["id"] for released_job in released_jobs]) == set(job_ids)


def test_find_studies_with_using_cursor_pagination_and_no_results(api_user_client):
    """Note: This test was added to demonstrate a bugfix for issue #1255."""

    # Define a filter that we expect to match no documents.
    filter_ = {"id": "no-such-id"}

    # Confirm it matches no documents.
    mdb = get_mongo_db()
    study_set = mdb.get_collection("study_set")
    assert study_set.count_documents(filter_) == 0

    # Build URL query parameters that include that filter.
    query_str = urlencode({
        "filter": filter_,
        "cursor": "*",
    })

    # Confirm the API endpoint returns an empty results list and a null "next_cursor" value.
    response = api_user_client.request("GET", f"/studies?{query_str}")
    assert response.status_code == 200
    res_body = response.json()
    assert res_body["meta"]["count"] == 0
    assert res_body["meta"]["next_cursor"] is None
    assert res_body["results"] == []


def test_create_job(api_site_client):
    """Test creating a new job via POST /jobs endpoint."""

    # Count the number of `jobs` in the collection.
    mdb = get_mongo_db()
    jobs_collection = mdb.get_collection("jobs")
    num_jobs_initial = jobs_collection.count_documents({})

    # Generate a dictionary representing a `Job`, remove its `id` and `created_at` fields
    # (since those aren't part of the `JobIn` model), and add an extra field to it (which
    # the `JobIn` model is currently configured to _ignore_, but not _forbid_).
    faker = Faker()
    job_name = "Job A"
    job: dict = faker.generate_jobs(1, name=job_name)[0]
    del job["id"]
    del job["created_at"]
    job["extra_field"] = "value"

    # Send the dictionary as JSON to the API endpoint to create a new job.
    response = api_site_client.request("POST", "/jobs", job)

    # Verify the response indicates success and its payload has the field and values we expect.
    assert response.status_code == status.HTTP_201_CREATED
    created_job = response.json()
    assert isinstance(created_job["id"], str) and len(created_job["id"]) > 0
    assert isinstance(created_job["created_at"], str) and len(created_job["created_at"]) > 0
    assert created_job["name"] == job_name  # optional field was preserved
    assert "extra_field" not in created_job  # unrecognized field was discarded

    # Verify the corresponding document has been added to the `jobs` collection.
    assert jobs_collection.count_documents({}) == num_jobs_initial + 1
    inserted_job = jobs_collection.find_one({"id": created_job["id"]})
    assert inserted_job is not None
    assert inserted_job["id"] == created_job["id"]
    assert inserted_job["name"] == created_job["name"]

    # 🧹 Clean up: Delete the inserted job.
    jobs_collection.delete_many({"id": created_job["id"]})
    assert jobs_collection.count_documents({}) == num_jobs_initial


def test_create_invalid_job(api_site_client):
    """Test creating an invalid job via POST /jobs endpoint."""

    # Count the number of `jobs` in the collection.
    mdb = get_mongo_db()
    jobs_collection = mdb.get_collection("jobs")
    num_jobs_initial = jobs_collection.count_documents({})

    # Define a dictionary representing an invalid `Job`.
    invalid_job: dict = {"i_am_missing": "some_required_fields"}

    # Send the dictionary as JSON to the API endpoint to create a new job.
    with pytest.raises(requests.HTTPError) as exc_info:
        _ = api_site_client.request("POST", "/jobs", invalid_job)
    assert exc_info.value.response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    # Verify no job was created.
    assert jobs_collection.count_documents({}) == num_jobs_initial


def test_create_job_without_auth_returns_401(base_url: str):
    """Test that `POST /jobs` without auth info returns HTTP 401 (not HTTP 500)."""

    # Count the number of `jobs` in the collection.
    mdb = get_mongo_db()
    jobs_collection = mdb.get_collection("jobs")
    num_jobs_initial = jobs_collection.count_documents({})

    # Generate a valid `JobIn` payload.
    faker = Faker()
    job: dict = faker.generate_jobs(1, name="My job name")[0]
    del job["id"]
    del job["created_at"]

    # Send the request without any authentication headers.
    response = requests.post(f"{base_url}/jobs", json=job)

    # Verify the response status code is 401 Unauthorized (i.e. 4xx, not 5xx).
    assert response.status_code == status.HTTP_401_UNAUTHORIZED

    # Verify that no job was created.
    assert jobs_collection.count_documents({}) == num_jobs_initial


def test_get_globus_tasks_by_id(api_user_client):
    """Test retrieving a Globus task by its ID via GET /wf_file_staging/globus_tasks/{task_id} endpoint."""

    mdb = get_mongo_db()
    allowances_collection = mdb.get_collection("_runtime.api.allow")
    allow_spec = {
        "username": api_user_client.username,
        "action": "/wf_file_staging",
    }
    allowances_collection.replace_one(allow_spec, allow_spec, upsert=True)
    globus = mdb.get_collection("wf_file_staging.globus_tasks")

    # Seed the `globus` collection with a document.
    faker = Faker()
    globus_records = faker.generate_globus_tasks(1)
    globus.insert_many(globus_records)
    seeded_record = globus_records[0]

    id = seeded_record['task_id']
    response = api_user_client.request(
        "GET",
        f"/wf_file_staging/globus_tasks/{id}",
    )


    # Verify the response indicates success and its payload matches the seeded record.
    assert response.status_code == status.HTTP_200_OK
    retrieved_record = response.json()
    assert retrieved_record["task_id"] == seeded_record["task_id"]
    assert retrieved_record["task_status"] == seeded_record["task_status"]

    # Clean up: Delete the inserted Globus task.
    allowances_collection.delete_many(allow_spec)
    globus.delete_many({"task_id": seeded_record["task_id"]})

def test_get_globus_tasks(api_user_client):
    """Test retrieving all Globus tasks via GET /wf_file_staging/globus_tasks endpoint."""

    mdb = get_mongo_db()
    allowances_collection = mdb.get_collection("_runtime.api.allow")
    allow_spec = {
        "username": api_user_client.username,
        "action": "/wf_file_staging",
    }
    allowances_collection.replace_one(allow_spec, allow_spec, upsert=True)
    globus = mdb.get_collection("wf_file_staging.globus_tasks")

    # Seed the `globus` collection with a document.
    faker = Faker()
    globus_records = faker.generate_globus_tasks(3)
    globus.insert_many(globus_records)
    seeded_record = globus_records[0]
    response = api_user_client.request(
        "GET",
        f"/wf_file_staging/globus_tasks",
    )

    # Verify the response indicates success and its payload matches the seeded record.
    assert response.status_code == status.HTTP_200_OK
    retrieved_records = response.json()
    assert len(retrieved_records["resources"]) == 3
    assert retrieved_records["resources"][0]["task_id"] == seeded_record["task_id"]
    assert retrieved_records["resources"][0]["task_status"] == seeded_record["task_status"]

    # Clean up: Delete the inserted Globus task.
    allowances_collection.delete_many(allow_spec)
    # delete all inserted records
    globus.delete_many({})

def test_create_globus_task(api_user_client):
    """Test creating a new Globus task via POST /wf_file_staging/globus_tasks endpoint."""

    mdb = get_mongo_db()
    allowances_collection = mdb.get_collection("_runtime.api.allow")
    allow_spec = {
        "username": api_user_client.username,
        "action": "/wf_file_staging",
    }
    allowances_collection.replace_one(allow_spec, allow_spec, upsert=True)
    globus = mdb.get_collection("wf_file_staging.globus_tasks")

    # Generate a `jgi_sample` dictionary to act as the request payload.
    faker = Faker()
    globus_records = faker.generate_globus_tasks(1)
    seeded_record = globus_records[0]
    response = api_user_client.request(
        "POST",
        f"/wf_file_staging/globus_tasks",
        seeded_record,
    )

    # Verify the response indicates success and its payload matches the seeded record.
    assert response.status_code == 201
    retrieved_records = response.json()
    assert retrieved_records["task_id"] == seeded_record["task_id"]
    assert retrieved_records["task_status"] == seeded_record["task_status"]

    # Clean up: Delete the inserted Globus task.
    allowances_collection.delete_many(allow_spec)
    globus.delete_many({"task_id": seeded_record["task_id"]})

def test_get_jgi_samples(api_user_client):
    """Test retrieving all JGI samples via GET /wf_file_staging/jgi_samples endpoint."""

    mdb = get_mongo_db()
    allowances_collection = mdb.get_collection("_runtime.api.allow")
    allow_spec = {
        "username": api_user_client.username,
        "action": "/wf_file_staging",
    }
    allowances_collection.replace_one(allow_spec, allow_spec, upsert=True)
    jgi_samples = mdb.get_collection("wf_file_staging.jgi_samples")

    # Seed the `jgi_samples` collection with some documents.
    faker = Faker()
    jgi_sample_records = faker.generate_jgi_samples(3)
    jgi_samples.insert_many(jgi_sample_records)
    seeded_record = jgi_sample_records[0]
    response = api_user_client.request(
        "GET",
        f"/wf_file_staging/jgi_samples",
    )

    # Verify the response indicates success and its payload matches the seeded record.
    assert response.status_code == status.HTTP_200_OK
    retrieved_records = response.json()
    assert len(retrieved_records["resources"]) == 3
    assert retrieved_records["resources"][0]["jdp_file_id"] == seeded_record["jdp_file_id"]
    assert retrieved_records["resources"][0]["jdp_file_status"] == seeded_record["jdp_file_status"]

    # Clean up: Delete the inserted allowance.
    allowances_collection.delete_many(allow_spec)
    # delete all inserted records
    jgi_samples.delete_many({})

def test_create_jgi_sample(api_user_client):
    """Test creating a new JGI sample via POST /wf_file_staging/jgi_samples endpoint."""

    mdb = get_mongo_db()
    allowances_collection = mdb.get_collection("_runtime.api.allow")
    allow_spec = {
        "username": api_user_client.username,
        "action": "/wf_file_staging",
    }
    allowances_collection.replace_one(allow_spec, allow_spec, upsert=True)
    jgi_samples_collection = mdb.get_collection("wf_file_staging.jgi_samples")

    # Generate a `wf_file_staging.jgi_samples` record to act as the request payload.
    faker = Faker()
    jgi_samples = faker.generate_jgi_samples(1)
    seeded_record = jgi_samples[0]
    response = api_user_client.request(
        "POST",
        f"/wf_file_staging/jgi_samples",
        seeded_record,
    )

    # Verify the response indicates success and its payload matches the seeded record.
    assert response.status_code == 201
    retrieved_records = response.json()
    assert retrieved_records["jdp_file_id"] == seeded_record["jdp_file_id"]
    assert retrieved_records["jdp_file_status"] == seeded_record["jdp_file_status"]

    # Clean up: Delete the inserted data.
    allowances_collection.delete_many(allow_spec)
    jgi_samples_collection.delete_many({"jdp_file_id": seeded_record["jdp_file_id"]})

def test_create_multiple_jgi_samples(api_user_client):
    """
    Test creating multiple JGI samples via POST /wf_file_staging/jgi_samples endpoint. 
    This is to test the validation in the endpoint.
    """

    mdb = get_mongo_db()
    allowances_collection = mdb.get_collection("_runtime.api.allow")
    allow_spec = {
        "username": api_user_client.username,
        "action": "/wf_file_staging",
    }
    allowances_collection.replace_one(allow_spec, allow_spec, upsert=True)
    jgi_samples_collection = mdb.get_collection("wf_file_staging.jgi_samples")

    # Generate multiple `wf_file_staging.jgi_samples` records
    faker = Faker()
    jgi_samples = faker.generate_jgi_samples(3)
    for record in jgi_samples:
        response = api_user_client.request(
            "POST",
            f"/wf_file_staging/jgi_samples",
            record,
        )

        # Verify the response indicates success and its payload matches the seeded record.
        assert response.status_code == 201
        retrieved_records = response.json()
        assert retrieved_records["jdp_file_id"] == record["jdp_file_id"]
        assert retrieved_records["jdp_file_status"] == record["jdp_file_status"]
    
    assert jgi_samples_collection.count_documents({}) == 3
    # Clean up: Delete the inserted data.
    allowances_collection.delete_many(allow_spec)
    jgi_samples_collection.delete_many({})


def test_create_sequencing_project_record(api_user_client):
    """Test creating a new Sequencing Project record via POST /sequencing_projects endpoint."""

    mdb = get_mongo_db()
    allowances_collection = mdb.get_collection("_runtime.api.allow")
    allow_spec = {
        "username": api_user_client.username,
        "action": "/wf_file_staging",
    }
    allowances_collection.replace_one(allow_spec, allow_spec, upsert=True)

    # Create a `JGISequencingProject` dictionary to act as the request payload.
    faker = Faker()
    sequencing_project_records = faker.generate_sequencing_projects(4)
    sequencing_project_to_create = sequencing_project_records[0]

    # Confirm a `JGISequencingProject` having the name we're about to use doesn't already exist.
    # TODO: What does the developer expect to happen when multiple `JGISequencingProject`s have the same `sequencing_project_name` value?
    sequencing_projects_collection = mdb.get_collection(WorkflowFileStagingCollectionName.JGI_SEQUENCING_PROJECTS.value)
    assert sequencing_projects_collection.count_documents({
        "sequencing_project_name": sequencing_project_to_create["sequencing_project_name"]
    }) == 0

    # Use the endpoint-under-test to insert the `JGISequencingProject`.
    response = api_user_client.request(
        "POST",
        "/wf_file_staging/jgi_sequencing_projects",
        sequencing_project_to_create,
    )

    # Verify the response indicates success and its payload reflects the request payload.
    assert response.status_code == status.HTTP_201_CREATED
    retrieved_records = response.json()
    assert retrieved_records["sequencing_project_name"] == sequencing_project_to_create["sequencing_project_name"]
    assert retrieved_records["jgi_proposal_id"] == sequencing_project_to_create["jgi_proposal_id"]
    assert retrieved_records["nmdc_study_id"] == sequencing_project_to_create["nmdc_study_id"]
    assert retrieved_records["sequencing_project_description"] == sequencing_project_to_create["sequencing_project_description"]

    # Clean up: Delete the allowance and the `JGISequencingProject`.
    allowances_collection.delete_many(allow_spec)
    sequencing_projects_collection.delete_many({"sequencing_project_name": sequencing_project_to_create["sequencing_project_name"]})


def test_get_sequencing_project_by_name(api_user_client):
    """Test retrieving a `JGISequencingProject` by its `sequencing_project_name` value."""

    # TODO: What does the developer expect to happen when multiple `JGISequencingProject`s have the same `sequencing_project_name` value?

    mdb = get_mongo_db()
    allowances_collection = mdb.get_collection("_runtime.api.allow")
    allow_spec = {
        "username": api_user_client.username,
        "action": "/wf_file_staging",
    }
    allowances_collection.replace_one(allow_spec, allow_spec, upsert=True)
    sequencing_projects_collection = mdb.get_collection(WorkflowFileStagingCollectionName.JGI_SEQUENCING_PROJECTS.value)

    # Seed the sequencing projects collection with a document having a specific name.
    faker = Faker()
    sequencing_project_records = faker.generate_sequencing_projects(1)
    sequencing_projects_collection.insert_many(sequencing_project_records)
    seeded_record = sequencing_project_records[0]
    sequencing_project_name = seeded_record['sequencing_project_name']

    # Retrieve the `JGISequencingProject` via the endpoint-under-test.
    response = api_user_client.request(
        "GET", 
        f"/wf_file_staging/jgi_sequencing_projects/{sequencing_project_name}",
    )

    # Verify the response indicates success and its payload matches the seeded record.
    assert response.status_code == status.HTTP_200_OK
    retrieved_record = response.json()
    assert retrieved_record["sequencing_project_name"] == seeded_record["sequencing_project_name"]
    assert retrieved_record["sequencing_project_description"] == seeded_record["sequencing_project_description"]
    assert retrieved_record["jgi_proposal_id"] == seeded_record["jgi_proposal_id"]
    assert retrieved_record["nmdc_study_id"] == seeded_record["nmdc_study_id"]

    # Clean up: Delete the allowance and the `JGISequencingProject`.
    allowances_collection.delete_many(allow_spec)
    sequencing_projects_collection.delete_many({"sequencing_project_name": seeded_record["sequencing_project_name"]})


def test_get_sequencing_project_records(api_user_client):
    """Test retrieving all JGISequencingProjects."""

    mdb = get_mongo_db()
    allowances_collection = mdb.get_collection("_runtime.api.allow")
    allow_spec = {
        "username": api_user_client.username,
        "action": "/wf_file_staging",
    }
    allowances_collection.replace_one(allow_spec, allow_spec, upsert=True)
    sequencing_project = mdb.get_collection(WorkflowFileStagingCollectionName.JGI_SEQUENCING_PROJECTS.value)

    # Seed the sequencing projects collection with some documents.
    faker = Faker()
    sequencing_project_records = faker.generate_sequencing_projects(3)
    sequencing_project.insert_many(sequencing_project_records)
    seeded_record = sequencing_project_records[0]

    # Retrieve all `JGISequencingProject` records via the endpoint-under-test.
    response = api_user_client.request(
        "GET",
        "/wf_file_staging/jgi_sequencing_projects",
    )

    # Verify the response indicates success and its payload reflects the seeded data.
    assert response.status_code == status.HTTP_200_OK
    response_payload = response.json()
    retrieved_records = response_payload["resources"]
    assert len(retrieved_records) == 3

    # Verify that all seeded records are present in the retrieved records (although
    # we do not know the order in which we will have retrieved them).
    seeded_names = {item["sequencing_project_name"] for item in sequencing_project_records}
    retrieved_names = {item["sequencing_project_name"] for item in retrieved_records}
    assert seeded_names == retrieved_names

    # Clean up: Delete the inserted allowance and the `JGISequencingProject`.
    allowances_collection.delete_many(allow_spec)
    sequencing_project.delete_many({"sequencing_project_name": seeded_record["sequencing_project_name"]})
