# type: ignore
"""Offline unit tests for the ``aredis_om.ai`` package.

Vectorizers are duck-typed fakes and clients are built without connecting, so
nothing here needs Redis, network access, or provider keys. End-to-end
coverage of the helpers lives in ``tests/test_ai_extensions.py``.
"""

from types import SimpleNamespace
from typing import List

import pytest
import redis

pytest.importorskip("redisvl")

from redis.asyncio.cluster import RedisCluster as AsyncRedisCluster  # noqa: E402

import aredis_om.ai as ai_package  # noqa: E402
from aredis_om import Field, JsonModel, VectorFieldOptions  # noqa: E402
from aredis_om.ai import _connection as ai_connection  # noqa: E402
from aredis_om.ai import embeddings as ai_embeddings  # noqa: E402
from aredis_om.ai._connection import (  # noqa: E402
    _async_connection_accepts,
    _connection_kwargs,
    _redisvl_clone_kwargs,
    _redisvl_compatible_client,
    _redisvl_native_resp3_shapes,
    _standalone_sync_twin,
    _strip_async_incompatible_pool_kwargs,
    is_async_client,
    resp2_client_for_model,
    sync_client_for_model,
)
from aredis_om.ai.cache import _default_cache_name  # noqa: E402
from aredis_om.ai.embeddings import (  # noqa: E402
    EmbeddingError,
    EmbeddingSpec,
    _maybe_attach_embedding_cache,
    _resolve_vectorizer_ref,
    embed_model_fields,
    embed_text,
    text_knn,
)
from aredis_om.model.model import RedisModelError  # noqa: E402


def py_test_mark_asyncio(f):
    return pytest.mark.asyncio(f)


DIMENSIONS = 4


# ── package-level lazy exports ─────────────────────────────────────────────


class TestLazyExports:
    def test_unknown_attribute_raises_attribute_error(self):
        with pytest.raises(AttributeError, match="has no attribute"):
            ai_package.definitely_not_exported

    def test_dir_lists_the_lazy_exports(self):
        listing = dir(ai_package)
        assert {"text_knn", "get_router", "embed_model_fields"} <= set(listing)

    def test_lazy_export_resolves_to_the_submodule_attribute(self):
        assert ai_package.embed_text is embed_text


# ── connection helpers ─────────────────────────────────────────────────────


def _client_with_kwargs(**kwargs):
    return SimpleNamespace(connection_pool=SimpleNamespace(connection_kwargs=kwargs))


class _FlakyPool:
    """Answers the first ``connection_kwargs`` read, then fails."""

    def __init__(self):
        self.reads = 0

    @property
    def connection_kwargs(self):
        self.reads += 1
        if self.reads > 1:
            raise RuntimeError("pool closed")
        return {"protocol": 3}


class TestLazyImportMessage:
    def test_names_the_extra_to_install(self):
        assert "pyredis-om[redisvl]" in ai_connection._lazy_import_message()


class TestIsAsyncClient:
    def test_async_cluster_instance(self):
        cluster = AsyncRedisCluster.__new__(AsyncRedisCluster)
        assert is_async_client(cluster) is True

    def test_sync_standalone_client(self):
        assert is_async_client(redis.Redis()) is False

    def test_plain_object(self):
        assert is_async_client(object()) is False


class TestConnectionKwargs:
    def test_standalone_pool_kwargs(self):
        client = _client_with_kwargs(host="example")
        assert _connection_kwargs(client) == {"host": "example"}

    def test_cluster_kwargs_come_from_the_nodes_manager(self):
        client = SimpleNamespace(
            nodes_manager=SimpleNamespace(connection_kwargs={"port": 7001})
        )
        assert _connection_kwargs(client) == {"port": 7001}

    def test_unknown_client_shape_yields_no_kwargs(self):
        assert _connection_kwargs(object()) == {}


class TestRedisvlCloneKwargs:
    def test_drops_protocol_none_values_and_unsupported_keywords(self):
        def constructor(self, host="h", port=6379, db=0):
            pass

        kwargs = _redisvl_clone_kwargs(
            {
                "host": "example",
                "port": None,
                "db": 0,
                "protocol": 3,
                "bogus": 1,
                "maint_notifications_config": object(),
            },
            constructor,
        )
        assert kwargs == {"host": "example", "db": 0}


class TestNativeResp3Shapes:
    def test_explicit_protocol_three_with_legacy_responses(self):
        assert _redisvl_native_resp3_shapes(_client_with_kwargs(protocol=3)) is True
        assert _redisvl_native_resp3_shapes(_client_with_kwargs(protocol="3")) is True

    def test_explicit_protocol_three_with_unified_responses(self):
        client = _client_with_kwargs(protocol=3, legacy_responses=False)
        assert _redisvl_native_resp3_shapes(client) is False

    def test_default_and_resp2_connections(self):
        assert _redisvl_native_resp3_shapes(_client_with_kwargs()) is False
        assert _redisvl_native_resp3_shapes(_client_with_kwargs(protocol=2)) is False

    def test_unparseable_protocol_is_not_native(self):
        assert (
            _redisvl_native_resp3_shapes(_client_with_kwargs(protocol="resp3")) is False
        )
        assert (
            _redisvl_native_resp3_shapes(_client_with_kwargs(protocol=object()))
            is False
        )


class TestAsyncConnectionAccepts:
    def test_only_declared_parameters_are_accepted(self, monkeypatch):
        import redis.asyncio.connection as aconn

        class _Connection:
            def __init__(self, socket_timeout=None):
                pass

        monkeypatch.setattr(aconn, "Connection", _Connection)
        assert _async_connection_accepts("socket_timeout") is True
        assert _async_connection_accepts("socket_keepalive") is False

    def test_a_class_without_an_init_in_the_mro_is_skipped(self, monkeypatch):
        import redis.asyncio.connection as aconn

        class _Base:
            __init__ = None

        class _Connection(_Base):
            def __init__(self, socket_timeout=None):
                pass

        monkeypatch.setattr(aconn, "Connection", _Connection)
        assert _async_connection_accepts("socket_timeout") is True
        assert _async_connection_accepts("socket_keepalive") is False


class TestStripAsyncIncompatiblePoolKwargs:
    def test_client_without_pool_kwargs_is_left_alone(self):
        _strip_async_incompatible_pool_kwargs(SimpleNamespace())
        _strip_async_incompatible_pool_kwargs(
            SimpleNamespace(connection_pool=SimpleNamespace(connection_kwargs=None))
        )

    def test_rejected_kwargs_are_removed_and_accepted_ones_kept(self, monkeypatch):
        kwargs = {
            "maint_notifications_config": object(),
            "maintenance_state": object(),
            "host": "h",
        }
        client = SimpleNamespace(
            connection_pool=SimpleNamespace(connection_kwargs=kwargs)
        )
        monkeypatch.setattr(
            ai_connection,
            "_async_connection_accepts",
            lambda kwarg: kwarg != "maintenance_state",
        )

        _strip_async_incompatible_pool_kwargs(client)

        assert set(kwargs) == {"maint_notifications_config", "host"}


class TestStandaloneSyncTwin:
    def test_default_protocol_kwargs_are_copied(self):
        source = redis.Redis(host="127.0.0.1", port=6380, db=0)
        twin = _standalone_sync_twin(source)
        kwargs = twin.connection_pool.connection_kwargs
        assert twin is not source
        assert (kwargs["host"], kwargs["port"], kwargs["db"]) == ("127.0.0.1", 6380, 0)

    def test_native_resp3_client_is_cloned_onto_the_default_protocol(self):
        twin = _standalone_sync_twin(redis.Redis(protocol=3))
        assert _redisvl_native_resp3_shapes(twin) is False
        assert twin.connection_pool.connection_kwargs.get("protocol") != 3

    def test_async_retry_object_is_not_forwarded(self):
        import redis.asyncio as aredis

        source = aredis.Redis()
        assert "retry" in source.connection_pool.connection_kwargs

        twin = _standalone_sync_twin(source)

        from redis.retry import Retry as SyncRetry

        assert isinstance(twin.connection_pool.connection_kwargs["retry"], SyncRetry)


class TestRedisvlCompatibleClient:
    def test_default_protocol_client_is_returned_unchanged(self):
        client = redis.Redis()
        assert _redisvl_compatible_client(client) is client

    def test_native_resp3_sync_client_is_cloned(self):
        client = redis.Redis(protocol=3)
        compatible = _redisvl_compatible_client(client)
        assert compatible is not client
        assert _redisvl_native_resp3_shapes(compatible) is False

    def test_cluster_clients_are_passed_through(self):
        sync_cluster = redis.cluster.RedisCluster.__new__(redis.cluster.RedisCluster)
        sync_cluster.nodes_manager = SimpleNamespace(connection_kwargs={"protocol": 3})
        assert _redisvl_compatible_client(sync_cluster) is sync_cluster

        async_cluster = AsyncRedisCluster.__new__(AsyncRedisCluster)
        async_cluster.nodes_manager = SimpleNamespace(connection_kwargs={"protocol": 3})
        assert _redisvl_compatible_client(async_cluster) is async_cluster

    def test_clone_failure_returns_the_original(self):
        client = SimpleNamespace(connection_pool=_FlakyPool())
        assert _redisvl_compatible_client(client) is client

    def test_native_resp3_async_client_is_cloned(self):
        import redis.asyncio as aredis

        client = aredis.Redis(protocol=3)

        compatible = _redisvl_compatible_client(client)

        assert compatible is not client
        assert _redisvl_native_resp3_shapes(compatible) is False


class TestSyncClientForModel:
    def test_sync_client_is_returned_with_a_shape_aware_ft(self):
        client = redis.Redis()
        assert sync_client_for_model(None, client, caller="unit") is client
        assert getattr(client, "_om_shape_aware", False) is True

    def test_async_cluster_cannot_be_converted(self):
        cluster = AsyncRedisCluster.__new__(AsyncRedisCluster)
        with pytest.raises(RedisModelError, match="async Redis Cluster"):
            sync_client_for_model(None, cluster, caller="unit")


class TestResp2ClientForModel:
    def test_sync_client_is_cloned_onto_resp2(self):
        source = redis.Redis(host="127.0.0.1", port=6380)
        clone = resp2_client_for_model(None, source, caller="unit", max_connections=7)
        kwargs = clone.connection_pool.connection_kwargs
        assert clone is not source
        assert kwargs["protocol"] == 2
        assert clone.connection_pool.max_connections == 7
        assert kwargs["host"] == "127.0.0.1"

    def test_async_client_is_cloned_onto_resp2(self):
        import redis.asyncio as aredis

        source = aredis.Redis(host="127.0.0.1", port=6380)

        clone = resp2_client_for_model(None, source, caller="unit", max_connections=5)

        assert isinstance(clone, aredis.Redis)
        assert clone.connection_pool.connection_kwargs["protocol"] == 2
        assert clone.connection_pool.max_connections == 5

    def test_default_connection_is_cloned(self):
        clone = resp2_client_for_model(None)

        assert clone.connection_pool.connection_kwargs["protocol"] == 2

    def test_exotic_client_is_returned_unchanged(self):
        client = object()
        assert resp2_client_for_model(None, client) is client


# ── cache naming ────────────────────────────────────────────────────────────


def _cache_model(global_prefix, model_prefix):
    meta = SimpleNamespace(
        global_key_prefix=global_prefix, model_key_prefix=model_prefix
    )
    return SimpleNamespace(_meta=meta)


class TestDefaultCacheName:
    def test_without_a_model_prefix_only_the_infix_is_used(self):
        assert _default_cache_name(_cache_model(None, ""), "embcache") == "embcache"

    def test_model_prefix_without_a_global_prefix(self):
        assert (
            _default_cache_name(_cache_model("", "orders"), "embcache")
            == "orders:embcache"
        )

    def test_global_and_model_prefixes_are_joined(self):
        model = _cache_model(":shop:", ":orders:")
        assert _default_cache_name(model, "embcache") == "shop:orders:embcache"

    def test_without_a_model_class(self):
        assert _default_cache_name(None, "embcache") == "embcache"


# ── embeddings ──────────────────────────────────────────────────────────────


class _DuckVectorizer:
    def __init__(self, error=None):
        self.calls = []
        self.cache = None
        self._error = error

    def embed(self, text):
        self.calls.append(text)
        if self._error is not None:
            raise self._error
        return [1.0] + [0.0] * (DIMENSIONS - 1)

    async def aembed(self, text):
        return self.embed(text)


def _flat_options():
    return VectorFieldOptions.flat(
        type=VectorFieldOptions.TYPE.FLOAT32,
        dimension=DIMENSIONS,
        distance_metric=VectorFieldOptions.DISTANCE_METRIC.COSINE,
    )


def _vector_field(source):
    return Field(
        vector_options=_flat_options(), vectorizer=_DuckVectorizer(), source=source
    )


class TestResolveVectorizerRef:
    def test_non_vectorizer_object_is_rejected(self):
        with pytest.raises(EmbeddingError, match="vectorizer= must be"):
            _resolve_vectorizer_ref(object())

    def test_vectorizer_instance_is_accepted_as_is(self):
        vectorizer = _DuckVectorizer()
        assert _resolve_vectorizer_ref(vectorizer) is vectorizer

    def test_spec_without_a_model_is_rejected(self):
        with pytest.raises(EmbeddingError, match="Invalid vectorizer spec"):
            _resolve_vectorizer_ref("openai")

    def test_unknown_provider_is_rejected(self):
        with pytest.raises(EmbeddingError, match="Unknown vectorizer provider"):
            _resolve_vectorizer_ref("nope:model-x")

    def test_provider_and_model_are_parsed(self, monkeypatch):
        import redisvl.utils.vectorize as vectorize

        created = []

        class _ProviderVectorizer:
            def __init__(self, model):
                created.append(model)

        monkeypatch.setattr(vectorize, "OpenAITextVectorizer", _ProviderVectorizer)
        vectorizer = _resolve_vectorizer_ref("OpenAI:text-embedding-3-small")
        assert isinstance(vectorizer, _ProviderVectorizer)
        assert created == ["text-embedding-3-small"]


class TestMaybeAttachEmbeddingCache:
    @staticmethod
    def _model(setting):
        return SimpleNamespace(_meta=SimpleNamespace(embedding_cache=setting))

    def test_existing_cache_is_respected(self):
        vectorizer = _DuckVectorizer()
        existing = object()
        vectorizer.cache = existing
        _maybe_attach_embedding_cache(vectorizer, self._model(True))
        assert vectorizer.cache is existing

    def test_cache_instance_is_attached_as_is(self):
        vectorizer = _DuckVectorizer()
        cache = object()
        _maybe_attach_embedding_cache(vectorizer, self._model(cache))
        assert vectorizer.cache is cache

    def test_disabled_setting_leaves_the_vectorizer_alone(self):
        vectorizer = _DuckVectorizer()
        _maybe_attach_embedding_cache(vectorizer, self._model(False))
        assert vectorizer.cache is None


class TestBuildEmbeddingSpecs:
    def test_vectorizer_requires_vector_options(self):
        with pytest.raises(RedisModelError, match="not a vector field"):

            class _NoOptions(JsonModel):
                body: str
                v: List[float] = Field(vectorizer="openai:m")

    def test_source_must_be_a_str_field(self):
        with pytest.raises(RedisModelError, match="must be a plain str"):

            class _IntSource(JsonModel):
                count: int
                v: List[float] = Field(
                    vector_options=_flat_options(),
                    vectorizer="openai:m",
                    source="count",
                )

    def test_vectorizer_must_be_a_spec_or_an_instance(self):
        with pytest.raises(RedisModelError, match="vectorizer= must be"):

            class _BadVectorizer(JsonModel):
                body: str
                v: List[float] = Field(
                    vector_options=_flat_options(), vectorizer=42, source="body"
                )


class TestEmbedText:
    @py_test_mark_asyncio
    async def test_provider_embedding_error_is_raised_as_is(self):
        spec = EmbeddingSpec(
            "v", "body", _DuckVectorizer(error=EmbeddingError("quota"))
        )
        with pytest.raises(EmbeddingError, match="^quota$"):
            await embed_text(spec, "hello")

    @py_test_mark_asyncio
    async def test_other_provider_errors_are_wrapped(self):
        spec = EmbeddingSpec("v", "body", _DuckVectorizer(error=RuntimeError("503")))
        with pytest.raises(EmbeddingError, match="Embedding failed for field 'v'"):
            await embed_text(spec, "hello")


class TestEmbedModelFields:
    @py_test_mark_asyncio
    async def test_model_without_embedding_fields_is_untouched(self):
        await embed_model_fields(SimpleNamespace())


class TestTextKnn:
    @py_test_mark_asyncio
    async def test_single_auto_embedding_field_is_inferred(self):
        class _Doc(JsonModel):
            body: str
            v: List[float] = _vector_field("body")

        knn = await text_knn(_Doc, "hello")

        assert knn.k == 10
        assert knn.vector_field.name == "v"

    @py_test_mark_asyncio
    async def test_field_name_selects_among_several(self):
        class _TwoVectors(JsonModel):
            title: str
            body: str
            t: List[float] = _vector_field("title")
            b: List[float] = _vector_field("body")

        knn = await text_knn(_TwoVectors, "hello", field_name="b", k=3)

        assert knn.k == 3
        assert knn.vector_field.name == "b"

    @py_test_mark_asyncio
    async def test_several_fields_require_a_field_name(self):
        class _TwoVectors(JsonModel):
            title: str
            body: str
            t: List[float] = _vector_field("title")
            b: List[float] = _vector_field("body")

        with pytest.raises(ValueError, match="multiple auto-embedding"):
            await text_knn(_TwoVectors, "hello")

    @py_test_mark_asyncio
    async def test_unknown_field_name_is_rejected(self):
        class _Doc(JsonModel):
            body: str
            v: List[float] = _vector_field("body")

        with pytest.raises(ValueError, match="is not an auto-embedding field"):
            await text_knn(_Doc, "hello", field_name="nope")
