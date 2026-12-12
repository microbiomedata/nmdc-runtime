"""
This module contains `pytest` fixture definitions that `pytest` will automatically
make available to all tests within this directory and its descendant directories.
Reference: https://docs.pytest.org/en/stable/reference/fixtures.html#conftest-py-sharing-fixtures-across-multiple-files

Note: We nest some imports within fixtures so that we don't have to execute those
      imports unless a test relies on one of the fixtures that actually _uses_
      the imported thing.

Note: The boolean `typing.TYPE_CHECKING` is always `False` when Python runs (including when this module
      is being imported), so the imports nested within it are only seen by static type checkers.
      We use `from __future__ import annotations` to tell Python to consider type annotations to
      just be plain strings, so that Python doesn't raise a `NameError` when it encounters them.
      Docs: https://mypy.readthedocs.io/en/stable/runtime_troubles.html#typing-type-checking
"""
from __future__ import annotations

import json
import os
from collections import defaultdict
from functools import lru_cache
from typing import TYPE_CHECKING, Any, Generator

import pytest
from _pytest.fixtures import FixtureRequest

if TYPE_CHECKING:
    from dagster._core.execution.context.invocation import DirectOpExecutionContext
    from pymongo.database import Database as MongoDatabase
    from nmdc_runtime.minter.adapters.repository import InMemoryIDStore
    from nmdc_runtime.site.resources import (
        MongoDB,
        RuntimeApiSiteClient,
        RuntimeApiUserClient,
    )


@pytest.fixture
def base_url() -> str:
    r"""Returns the base URL of the API."""

    base_url = os.getenv("API_HOST")
    assert isinstance(base_url, str), "Base URL is not defined"
    return base_url


@pytest.fixture
def api_site_client() -> RuntimeApiSiteClient:
    from nmdc_runtime.api.db.mongo import get_mongo_db
    from nmdc_runtime.site.resources import RuntimeApiSiteClient
    from tests.lib.resources import ensure_test_resources

    mdb = get_mongo_db()
    rs = ensure_test_resources(mdb)
    return RuntimeApiSiteClient(base_url=os.getenv("API_HOST"), **rs["site_client"])


@pytest.fixture
def api_user_client() -> RuntimeApiUserClient:
    from nmdc_runtime.api.db.mongo import get_mongo_db
    from nmdc_runtime.site.resources import RuntimeApiUserClient
    from tests.lib.resources import ensure_test_resources

    mdb = get_mongo_db()
    rs = ensure_test_resources(mdb)
    return RuntimeApiUserClient(base_url=os.getenv("API_HOST"), **rs["user"])


@pytest.fixture()
def api_admin_user_client(api_user_client):
    """Yields an API user client for a user having admin privileges."""
    from nmdc_runtime.api.db.mongo import get_mongo_db

    mdb = get_mongo_db()

    username = api_user_client.username
    site_for_admins = "nmdc-runtime-useradmin"

    # Check whether the user is already an admin.
    is_admin_initially = mdb.users.find_one({
        "username": username,
        "site_admin": site_for_admins,  # matches if in list
    }) is not None

    # If the user isn't already an admin, make them one now.
    if not is_admin_initially:
        mdb.users.update_one(
            {"username": username},
            {"$addToSet": {"site_admin": site_for_admins}},  # adds to list
        )

    yield api_user_client

    # Cleanup: If we made the user an admin earlier, revert them back into a non-admin now.
    if not is_admin_initially:
        mdb.users.update_one(
            {"username": username},
            {"$pull": {"site_admin": site_for_admins}},  # removes from list
        )


def minting_request():
    from nmdc_runtime.minter.config import requesters, schema_classes, services
    from nmdc_runtime.minter.domain.model import MintingRequest

    return MintingRequest(
        **{
            "service": services()[0],
            "requester": requesters()[0],
            "schema_class": schema_classes()[0],
            "how_many": 1,
        }
    )


def draft_identifier():
    from nmdc_runtime.minter.config import shoulders, typecodes
    from nmdc_runtime.minter.domain.model import Identifier

    id_ = "nmdc:bsm-11-z8x8p723"
    return Identifier(
        **{
            "id": id_,
            "name": id_,
            "typecode": {
                "id": next(d["id"] for d in typecodes() if d["name"] == "bsm")
            },
            "shoulder": {"id": next(d["id"] for d in shoulders() if d["name"] == "11")},
            "status": "draft",
        }
    )


@lru_cache
def get_mongo_test_db() -> MongoDatabase:
    from pymongo import MongoClient

    from nmdc_runtime.api.core.util import import_via_dotted_path

    _client = MongoClient(
        host=os.getenv("MONGO_HOST"),
        username=os.getenv("MONGO_USERNAME"),
        password=os.getenv("MONGO_PASSWORD"),
        directConnection=True,
    )
    db: MongoDatabase = _client[os.getenv("MONGO_TEST_DBNAME")]

    for coll_name in [
        "typecodes",
        "shoulders",
        "services",
        "requesters",
        "schema_classes",
    ]:
        db[f"minter.{coll_name}"].drop()
        db[f"minter.{coll_name}"].insert_many(
            import_via_dotted_path(f"nmdc_runtime.minter.config.{coll_name}")()
        )

    return db


@lru_cache()
def get_test_inmemoryidstore() -> InMemoryIDStore:
    from nmdc_runtime.minter.adapters.repository import InMemoryIDStore
    from nmdc_runtime.minter.config import (
        requesters,
        schema_classes,
        services,
        shoulders,
        typecodes,
    )

    return InMemoryIDStore(
        services=services(),
        shoulders=shoulders(),
        typecodes=typecodes(),
        requesters=requesters(),
        schema_classes=schema_classes(),
    )


@pytest.fixture
def client_config():
    return {
        "dbname": os.getenv("MONGO_DBNAME"),
        "host": os.getenv("MONGO_HOST"),
        "password": os.getenv("MONGO_PASSWORD"),
        "username": os.getenv("MONGO_USERNAME"),
    }


@pytest.fixture
def op_context(client_config):
    from dagster import build_op_context

    from nmdc_runtime.site.resources import mongo_resource

    return build_op_context(
        resources={"mongo": mongo_resource.configured(client_config)}
    )


# A declarative representation -- specifically, a LinkML CollectionInstance
# <https://linkml.io/linkml-model/latest/docs/specification/02instances/#collections> --
# of the `nmdc:Database` constructed in the body of `test_find_data_objects_for_study_having_one`.
_test_sty = "nmdc:sty-11-r2h77870"
_test_bsm = "nmdc:bsm-11-6zd5nb38"
_test_dobj = "nmdc:dobj-11-cpv4y420"
_test_omprc = "nmdc:omprc-11-nmtj1g51"


@pytest.fixture
def docs_1ea_bsm_sty_omprc_wfmgan_dobj():
    return [
        {
            "id": _test_sty,
            "type": "nmdc:Study",
            "study_category": "research_study",
        },
        {
            "id": _test_bsm,
            "type": "nmdc:Biosample",
            "associated_studies": [_test_sty],
            "env_broad_scale": {
                "has_raw_value": "ENVO_00000446",
                "term": {
                    "id": "ENVO:00000446",
                    "name": "terrestrial biome",
                    "type": "nmdc:OntologyClass",
                },
                "type": "nmdc:ControlledIdentifiedTermValue",
            },
            "env_local_scale": {
                "has_raw_value": "ENVO_00005801",
                "term": {
                    "id": "ENVO:00005801",
                    "name": "rhizosphere",
                    "type": "nmdc:OntologyClass",
                },
                "type": "nmdc:ControlledIdentifiedTermValue",
            },
            "env_medium": {
                "has_raw_value": "ENVO_00001998",
                "term": {
                    "id": "ENVO:00001998",
                    "name": "soil",
                    "type": "nmdc:OntologyClass",
                },
                "type": "nmdc:ControlledIdentifiedTermValue",
            },
        },
        {
            "id": _test_omprc,
            "type": "nmdc:NucleotideSequencing",
            "has_input": [_test_bsm],
            "associated_studies": [_test_sty],
            "analyte_category": "metagenome",
        },
        {
            "id": "nmdc:wfmgan-11-fqq66x60.1",
            "type": "nmdc:MetagenomeAnnotation",
            "has_input": [_test_bsm],
            "has_output": [_test_dobj],
            "was_informed_by": [_test_omprc],
            "started_at_time": "2023-03-24T02:02:59.479107+00:00",
            "ended_at_time": "2023-03-24T02:02:59.479129+00:00",
            "execution_resource": "JGI",
            "git_url": "https://www.example.com",
        },
        {
            "id": _test_dobj,
            "type": "nmdc:DataObject",
            "name": "Raw sequencer read data",
            "description": "Metagenome Raw Reads for nmdc:omprc-11-nmtj1g51",
        },
    ]


@pytest.fixture
def seeded_db(
    request: FixtureRequest, op_context: DirectOpExecutionContext
) -> Generator[MongoDatabase, Any, None]:
    from pymongo import ReplaceOne

    from nmdc_runtime.site.ops.alldocs import materialize_alldocs
    from nmdc_runtime.util import (
        get_class_name_to_collection_names_map,
        nmdc_schema_view,
    )

    seed_docs = request.getfixturevalue(request.param)
    mongo: MongoDB = op_context.resources.mongo
    class_name_to_collection_names_map = get_class_name_to_collection_names_map(
        nmdc_schema_view()
    )

    # group collection instances by target collection
    docs_by_collection_name = defaultdict(list)
    for doc in seed_docs:
        collection_name = class_name_to_collection_names_map[
            doc["type"].removeprefix("nmdc:")
        ][0]
        docs_by_collection_name[collection_name].append(doc)

    # Seed the db.
    # Replace existing docs with new ones if necessary, i.e. tolerate being given a "dirty" db.
    with mongo.client.start_session() as session:
        with session.start_transaction():
            for collection_name, docs in docs_by_collection_name.items():
                write_requests = [
                    ReplaceOne({"id": doc["id"]}, doc, upsert=True) for doc in docs
                ]
                if write_requests:
                    mongo.db.get_collection(collection_name).bulk_write(
                        write_requests, session=session, ordered=False
                    )
    # XXX nest `materialize_alldocs` in above transaction?
    materialize_alldocs(op_context)

    yield mongo.db

    # 🧹 Clean up.
    with mongo.client.start_session() as session:
        with session.start_transaction():
            for collection_name, docs in docs_by_collection_name.items():
                mongo.db.get_collection(collection_name).delete_many(
                    {"id": {"$in": [d["id"] for d in docs]}}, session=session
                )
    materialize_alldocs(op_context)


@pytest.fixture
def docs_for_seeded_db_for_changesheet_study_update():
    from nmdc_runtime.util import REPO_ROOT_DIR

    # alternative: `return Faker().generate_studies(1, id="nmdc:sty-11-pzmd0x14")`
    with open(
        REPO_ROOT_DIR.joinpath("tests", "files", f"nmdc_sty-11-pzmd0x14.json")
    ) as f:
        return [json.load(f)]
