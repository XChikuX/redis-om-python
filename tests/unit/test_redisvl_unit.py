# type: ignore
"""Offline unit tests for ``aredis_om.redisvl`` helpers that never touch Redis.

Clients are built without connecting, model databases are sync clients, and
redisvl index classes are replaced by recording fakes where the helper under
test would otherwise open a connection. End-to-end coverage lives in
``tests/test_redisvl_integration.py``.
"""

import importlib
import sys
from typing import List

import pytest
import redis

pytest.importorskip("redisvl")

import aredis_om.redisvl  # noqa: E402
from aredis_om import Field, JsonModel, VectorFieldOptions  # noqa: E402
from aredis_om.redisvl import (  # noqa: E402
    _server_index_count,
    _sql_client_pool_size,
    _validate_json_schema_overrides,
    get_redisvl_index,
    redisvl_sql_query,
    to_redisvl_mcp_config,
    to_redisvl_schema,
)


def py_test_mark_asyncio(f):
    return pytest.mark.asyncio(f)


URL = "redis://localhost:6379"


def _flat_options():
    return VectorFieldOptions.flat(
        type=VectorFieldOptions.TYPE.FLOAT32,
        dimension=4,
        distance_metric=VectorFieldOptions.DISTANCE_METRIC.COSINE,
    )


# ── schema conversion ───────────────────────────────────────────────────────


class TestToRedisvlSchemaSvs:
    def test_svs_specific_attributes_are_forwarded(self):
        class _SvsDoc(JsonModel, index=True):
            embedding: List[float] = Field(
                vector_options=VectorFieldOptions.svs(
                    type=VectorFieldOptions.TYPE.FLOAT32,
                    dimension=4,
                    distance_metric=VectorFieldOptions.DISTANCE_METRIC.COSINE,
                    compression="LVQ4",
                    training_threshold=1000,
                    epsilon=0.5,
                )
            )

        attrs = to_redisvl_schema(_SvsDoc).fields["embedding"].attrs

        assert attrs.datatype.value == "FLOAT32"
        assert attrs.dims == 4
        assert attrs.compression.value == "LVQ4"
        assert attrs.training_threshold == 1000
        assert attrs.epsilon == 0.5


# ── index construction ──────────────────────────────────────────────────────


class TestGetRedisvlIndex:
    def test_sync_model_database_returns_a_sync_index(self):
        from redisvl.index import SearchIndex

        class _Doc(JsonModel, index=True):
            title: str = Field(index=True)

        _Doc.Meta.database = redis.Redis()

        index = get_redisvl_index(_Doc, async_client=False)

        assert isinstance(index, SearchIndex)
        assert index._redis_client is _Doc.Meta.database


# ── SQL helper internals ────────────────────────────────────────────────────


class _SyncLikeClient:
    def __init__(self, reply=None, error=None):
        self._reply = reply
        self._error = error

    def execute_command(self, *args):
        if self._error is not None:
            raise self._error
        return self._reply


class _AsyncLikeClient:
    __module__ = "redis.asyncio"

    def __init__(self, reply=None, error=None):
        self._reply = reply
        self._error = error

    async def execute_command(self, *args):
        if self._error is not None:
            raise self._error
        return self._reply


class TestServerIndexCount:
    @py_test_mark_asyncio
    async def test_sync_client(self):
        assert await _server_index_count(_SyncLikeClient(reply=["a", "b"])) == 2

    @py_test_mark_asyncio
    async def test_async_client(self):
        assert await _server_index_count(_AsyncLikeClient(reply=["a"])) == 1

    @py_test_mark_asyncio
    async def test_a_failed_probe_is_unknown(self):
        client = _AsyncLikeClient(error=RuntimeError("FT._LIST denied"))
        assert await _server_index_count(client) is None


class TestSqlClientPoolSize:
    @py_test_mark_asyncio
    async def test_load_all_sizes_the_pool_from_the_index_count(self):
        client = _SyncLikeClient(reply=["a", "b"])
        options = {"schema_cache_strategy": "load_all"}
        assert await _sql_client_pool_size(client, options) == 100

    @py_test_mark_asyncio
    async def test_unknown_index_count_keeps_the_pool_default(self):
        client = _SyncLikeClient(error=RuntimeError("denied"))
        options = {"schema_cache_strategy": "load_all"}
        assert await _sql_client_pool_size(client, options) is None


@pytest.fixture
def sql_model():
    class _Product(JsonModel, index=True):
        id: str = Field(primary_key=True, index=True)
        title: str = Field(index=True)

        class Meta:
            index_name = "unit_products_for_coverage"

    return _Product


class TestSqlQueryTarget:
    @py_test_mark_asyncio
    async def test_index_without_a_client_is_used_as_is(self, sql_model, monkeypatch):
        pytest.importorskip("sql_redis")
        queried = []

        class _Index:
            async def query(self, query):
                queried.append(query)
                return [{"id": "1"}]

        sql = "SELECT id FROM unit_products_for_coverage"
        rows = await redisvl_sql_query(sql_model, sql, index=_Index())

        assert rows == [{"id": "1"}]
        assert len(queried) == 1

    @py_test_mark_asyncio
    async def test_sync_model_database_queries_through_a_sync_index(
        self, sql_model, monkeypatch
    ):
        pytest.importorskip("sql_redis")
        import redisvl.index as redisvl_index

        built = []

        class _Index:
            def __init__(self, schema, redis_client):
                built.append(redis_client)

            async def query(self, query):
                return []

        monkeypatch.setattr(redisvl_index, "SearchIndex", _Index)
        sql_model.Meta.database = redis.Redis()

        sql = "SELECT id FROM unit_products_for_coverage"
        assert await redisvl_sql_query(sql_model, sql) == []

        assert len(built) == 1
        assert built[0].connection_pool.connection_kwargs["protocol"] == 2


# ── MCP config generation ───────────────────────────────────────────────────


class TestValidateJsonSchemaOverrides:
    def test_non_dict_field_entries_are_ignored(self):
        _validate_json_schema_overrides(
            "_Doc", {"fields": ["not-a-dict", {"name": "title"}]}
        )

    def test_path_must_match_the_field_name(self):
        overrides = {"fields": [{"name": "title", "path": "$.other"}]}
        with pytest.raises(ValueError, match="paths must be"):
            _validate_json_schema_overrides("_Doc", overrides)


class TestMcpConfigBindings:
    def test_vector_search_requires_a_vector_field(self):
        class _TextOnly(JsonModel, index=True):
            title: str = Field(index=True)

        with pytest.raises(ValueError, match="has no vector field"):
            to_redisvl_mcp_config([_TextOnly], URL, search_type="vector")

    def test_fulltext_search_requires_a_full_text_field(self):
        class _VectorOnly(JsonModel, index=True):
            embedding: List[float] = Field(vector_options=_flat_options())

        with pytest.raises(ValueError, match="has no full_text_search field"):
            to_redisvl_mcp_config([_VectorOnly], URL, search_type="fulltext")

    def test_hybrid_binding_carries_both_field_names_and_the_vectorizer(self):
        class _Doc(JsonModel, index=True):
            title: str = Field(full_text_search=True)
            embedding: List[float] = Field(vector_options=_flat_options())

        vectorizers = {
            "_Doc": {
                "class": "OpenAITextVectorizer",
                "model": "text-embedding-3-small",
            }
        }
        overrides = {"_Doc": {"fields": [{"name": "title", "path": "$.title"}]}}

        config = to_redisvl_mcp_config(
            [_Doc],
            URL,
            search_type="hybrid",
            descriptions={"_Doc": "Product catalog"},
            vectorizers=vectorizers,
            schema_overrides=overrides,
        )

        binding = config["indexes"]["_Doc"]
        assert binding["search"] == {"type": "hybrid"}
        assert binding["runtime"] == {
            "vector_field_name": "embedding",
            "text_field_name": "title_fts",
        }
        assert binding["vectorizer"] == vectorizers["_Doc"]
        assert binding["description"] == "Product catalog"
        assert binding["schema_overrides"] == overrides["_Doc"]
        assert binding["read_only"] is True
        assert config["server"]["builtin_tools"] == {"upsert-records": "disabled"}

    def test_writable_servers_enable_the_upsert_tool(self):
        class _Doc(JsonModel, index=True):
            title: str = Field(full_text_search=True)
            embedding: List[float] = Field(vector_options=_flat_options())

        vectorizers = {"_Doc": {"class": "OpenAITextVectorizer", "model": "m"}}

        config = to_redisvl_mcp_config(
            [_Doc], URL, read_only=False, search_type="vector", vectorizers=vectorizers
        )

        assert config["server"]["builtin_tools"] == {}
        assert config["indexes"]["_Doc"]["read_only"] is False


# ── PEP 562 lazy re-exports ────────────────────────────────────────────────


class TestLazyReexports:
    def test_one_forwarding_case_per_forward_module(self):
        cases = {
            "redisvl.index": "SearchIndex",
            "redisvl.query": "VectorQuery",
            "redisvl.query.filter": "Tag",
            "redisvl.schema": "IndexSchema",
        }
        for module_name, attr in cases.items():
            value = getattr(aredis_om.redisvl, attr)

            assert value is getattr(importlib.import_module(module_name), attr)
            assert value.__module__.startswith("redisvl")

    def test_index_classes_are_the_real_redisvl_classes(self):
        from redisvl.index import AsyncSearchIndex, SearchIndex

        assert aredis_om.redisvl.AsyncSearchIndex is AsyncSearchIndex
        assert aredis_om.redisvl.SearchIndex is SearchIndex

    def test_every_promised_name_resolves(self):
        for name in aredis_om.redisvl.__all__:
            assert getattr(aredis_om.redisvl, name) is not None

    def test_names_outside_all_resolve_opportunistically(self):
        # ``HybridQuery`` is deliberately absent from __all__ (newer redisvl
        # surface) but must still resolve when the installed redisvl has it.
        assert getattr(aredis_om.redisvl, "HybridQuery").__module__.startswith(
            "redisvl"
        )

    def test_unknown_name_raises_attribute_error(self):
        # A typo must stay an AttributeError so hasattr()-style probing is
        # truthful when redisvl *is* installed.
        with pytest.raises(AttributeError, match="no attribute"):
            getattr(aredis_om.redisvl, "VectorQeury")

    def test_private_names_never_forward(self, monkeypatch):
        monkeypatch.setitem(sys.modules, "redisvl", None)

        with pytest.raises(AttributeError):
            getattr(aredis_om.redisvl, "_secret")

    def test_missing_redisvl_raises_friendly_import_error(self, monkeypatch):
        stale = [
            key for key in sys.modules if key == "redisvl" or key.startswith("redisvl.")
        ]
        for key in stale:
            monkeypatch.delitem(sys.modules, key, raising=False)
        monkeypatch.setitem(sys.modules, "redisvl", None)

        with pytest.raises(ImportError, match=r"pyredis-om\[redisvl\]"):
            getattr(aredis_om.redisvl, "VectorQuery")
