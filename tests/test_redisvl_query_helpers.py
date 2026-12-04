"""Tests for the redisvl advanced-query wrappers.

Covers ``redisvl_multi_vector_search``, ``redisvl_sql_query``, and
``resp2_client_for_model``: input forms, SQL semantics, the RESP2/RESP3 x
decoded/raw connection matrix, and error paths (lazy imports, empty or
invalid inputs, cluster rejection, non-SQL index names).
"""

import asyncio
import builtins
import sys
import uuid
from typing import List

import pytest
import pytest_asyncio
import redis

from aredis_om import (
    Field,
    JsonModel,
    Migrator,
    RedisModelError,
    VectorFieldOptions,
    get_redis_connection,
)
from aredis_om.ai._connection import resp2_client_for_model
from aredis_om.redisvl import (
    get_redisvl_index,
    redisvl_multi_vector_search,
    redisvl_sql_query,
)

from .conftest import py_test_mark_asyncio, valkey_unsupported

try:
    from redisvl.query import MultiVectorQuery, SQLQuery  # noqa: F401
    from redisvl.query.aggregate import Vector
    from redisvl.query.filter import Num
except ImportError:  # pragma: no cover - dev extras include redisvl
    pytest.skip("requires the optional redisvl package", allow_module_level=True)

try:
    import sql_redis  # noqa: F401

    HAS_SQL_REDIS = True
except ImportError:  # pragma: no cover - dev group includes sql-redis
    HAS_SQL_REDIS = False

requires_sql_redis = pytest.mark.skipif(
    not HAS_SQL_REDIS, reason="requires the redisvl[sql-redis] extra"
)

DIM = 4

# Connection variants every helper must work against.
CONNECTION_MATRIX = [
    pytest.param({"protocol": 2, "decode_responses": True}, id="resp2-decoded"),
    pytest.param({"protocol": 2, "decode_responses": False}, id="resp2-raw"),
    pytest.param({}, id="default-decoded"),
    pytest.param({"decode_responses": False}, id="default-raw"),
    pytest.param({"protocol": 3, "decode_responses": True}, id="resp3-decoded"),
]


def _make_doc(database, index_name: str, cls_name: str = "Doc"):
    """Build a JsonModel with two vector fields, bound to *database*.

    Every model gets its own key prefix as well as its own index name:
    indexes are built over a PREFIX, so a shared prefix would make each
    index see the documents of every other test's model (and a ``DD``
    teardown would delete them).
    """
    model_prefix = f"u9test:{index_name}"
    ns = {
        "JsonModel": JsonModel,
        "Field": Field,
        "VectorFieldOptions": VectorFieldOptions,
        "List": List,
        "database": database,
        "DIM": DIM,
    }
    code = f"""
class {cls_name}(JsonModel, index=True):
    title: str = Field(index=True)
    views: int = Field(index=True, sortable=True)
    emb_a: List[float] = Field(
        default_factory=list,
        vector_options=VectorFieldOptions.flat(
            type=VectorFieldOptions.TYPE.FLOAT32,
            dimension=DIM,
            distance_metric=VectorFieldOptions.DISTANCE_METRIC.COSINE,
        ),
    )
    emb_b: List[float] = Field(
        default_factory=list,
        vector_options=VectorFieldOptions.flat(
            type=VectorFieldOptions.TYPE.FLOAT32,
            dimension=DIM,
            distance_metric=VectorFieldOptions.DISTANCE_METRIC.COSINE,
        ),
    )

    class Meta:
        global_key_prefix = {model_prefix!r}
        index_name = {index_name!r}
        database = database
"""
    exec(code, ns)
    return ns[cls_name]


def _unique_index(prefix: str) -> str:
    safe = "".join(ch if ch.isalnum() else "_" for ch in prefix)[-12:]
    return f"u9_{safe}_{uuid.uuid4().hex[:12]}"


async def _drop(model_cls) -> None:
    try:
        await model_cls.db().execute_command(
            "FT.DROPINDEX", model_cls.Meta.index_name, "DD"
        )
    except Exception:  # pragma: no cover - best-effort cleanup
        pass


async def _seed(model_cls) -> None:
    await Migrator().run()
    await model_cls(
        title="alpha", views=3, emb_a=[1, 0, 0, 0], emb_b=[1, 0, 0, 0]
    ).save()
    await model_cls(
        title="beta", views=9, emb_a=[0, 1, 0, 0], emb_b=[0, 1, 0, 0]
    ).save()
    await model_cls(
        title="gamma", views=7, emb_a=[0, 0, 1, 0], emb_b=[0, 0, 1, 0]
    ).save()
    for _ in range(200):
        if await model_cls.find().count() == 3:
            return
        await asyncio.sleep(0.05)
    raise AssertionError("index did not become queryable")


@pytest_asyncio.fixture
async def doc_model(redis, key_prefix):
    model_cls = _make_doc(redis, _unique_index(key_prefix))
    try:
        await _seed(model_cls)
        yield model_cls
    finally:
        await _drop(model_cls)


# ── redisvl_multi_vector_search ─────────────────────────────────────────


class TestMultiVectorSearch:
    pytestmark = valkey_unsupported("multiple VECTOR_RANGE predicates per query")

    @py_test_mark_asyncio
    async def test_mapping_vectors_returns_best_first(self, doc_model):
        rows = await redisvl_multi_vector_search(
            doc_model,
            {"emb_a": [1, 0, 0, 0], "emb_b": [1, 0, 0, 0]},
            return_fields=["title"],
            num_results=3,
        )
        assert [row["title"] for row in rows][0] == "alpha"
        assert len(rows) == 3
        # redisvl's aggregate rows keep per-vector scores + combined_score.
        assert {"score_0", "score_1", "combined_score"} <= set(rows[0])

    @py_test_mark_asyncio
    async def test_accepts_single_vector(self, doc_model):
        rows = await redisvl_multi_vector_search(
            doc_model,
            Vector(vector=[1, 0, 0, 0], field_name="emb_a"),
            return_fields=["title"],
            num_results=1,
        )
        assert [row["title"] for row in rows] == ["alpha"]

    @py_test_mark_asyncio
    async def test_accepts_vector_sequence(self, doc_model):
        rows = await redisvl_multi_vector_search(
            doc_model,
            [
                Vector(vector=[1, 0, 0, 0], field_name="emb_a"),
                Vector(vector=[1, 0, 0, 0], field_name="emb_b"),
            ],
            return_fields=["title"],
            num_results=1,
        )
        assert [row["title"] for row in rows] == ["alpha"]

    @py_test_mark_asyncio
    async def test_return_fields_are_honored(self, doc_model):
        rows = await redisvl_multi_vector_search(
            doc_model,
            {"emb_a": [1, 0, 0, 0], "emb_b": [1, 0, 0, 0]},
            return_fields=["title"],
            num_results=1,
        )
        assert rows[0]["title"] == "alpha"
        assert "views" not in rows[0]

    @py_test_mark_asyncio
    async def test_num_results_caps_rows(self, doc_model):
        rows = await redisvl_multi_vector_search(
            doc_model,
            {"emb_a": [1, 0, 0, 0], "emb_b": [1, 0, 0, 0]},
            num_results=2,
        )
        assert len(rows) == 2

    @py_test_mark_asyncio
    async def test_filter_expression(self, doc_model):
        rows = await redisvl_multi_vector_search(
            doc_model,
            {"emb_a": [1, 0, 0, 0], "emb_b": [1, 0, 0, 0]},
            return_fields=["title"],
            filter_expression=Num("views") > 5,
            num_results=3,
        )
        assert {row["title"] for row in rows} == {"beta", "gamma"}

    @py_test_mark_asyncio
    async def test_explicit_index_is_used(self, doc_model):
        index = get_redisvl_index(doc_model)
        rows = await redisvl_multi_vector_search(
            doc_model,
            {"emb_a": [1, 0, 0, 0], "emb_b": [1, 0, 0, 0]},
            return_fields=["title"],
            num_results=1,
            index=index,
        )
        assert [row["title"] for row in rows] == ["alpha"]

    @py_test_mark_asyncio
    async def test_empty_mapping_raises(self, doc_model):
        with pytest.raises(ValueError, match="empty"):
            await redisvl_multi_vector_search(doc_model, {})

    @py_test_mark_asyncio
    async def test_empty_sequence_raises(self, doc_model):
        with pytest.raises(ValueError, match="empty"):
            await redisvl_multi_vector_search(doc_model, [])

    @py_test_mark_asyncio
    async def test_invalid_vectors_type_raises(self, doc_model):
        with pytest.raises(TypeError, match="must be a redisvl Vector"):
            await redisvl_multi_vector_search(doc_model, 42)

    @py_test_mark_asyncio
    async def test_lazy_import_error(self, doc_model, monkeypatch):
        monkeypatch.setitem(sys.modules, "redisvl", None)
        with pytest.raises(ImportError, match="requires the 'redisvl' package"):
            await redisvl_multi_vector_search(doc_model, {"emb_a": [1, 0, 0, 0]})

    @pytest.mark.parametrize("conn_kwargs", CONNECTION_MATRIX)
    @py_test_mark_asyncio
    async def test_connection_matrix(self, conn_kwargs, key_prefix):
        client = get_redis_connection(**conn_kwargs)
        model_cls = _make_doc(client, _unique_index(key_prefix))
        try:
            await _seed(model_cls)
            rows = await redisvl_multi_vector_search(
                model_cls,
                {"emb_a": [1, 0, 0, 0], "emb_b": [1, 0, 0, 0]},
                return_fields=["title"],
                num_results=1,
            )
            assert [row["title"] for row in rows] == ["alpha"]
        finally:
            await _drop(model_cls)


# ── redisvl_sql_query ───────────────────────────────────────────────────


class TestSqlQuery:
    @requires_sql_redis
    @py_test_mark_asyncio
    async def test_select_returns_rows(self, doc_model):
        rows = await redisvl_sql_query(
            doc_model,
            f"SELECT title, views FROM {doc_model.Meta.index_name}",
        )
        assert {row["title"] for row in rows} == {"alpha", "beta", "gamma"}

    @requires_sql_redis
    @py_test_mark_asyncio
    async def test_where_clause_and_order_by(self, doc_model):
        rows = await redisvl_sql_query(
            doc_model,
            f"SELECT title, views FROM {doc_model.Meta.index_name} "
            "WHERE views > 5 ORDER BY views DESC",
        )
        assert [row["title"] for row in rows] == ["beta", "gamma"]

    @requires_sql_redis
    @py_test_mark_asyncio
    async def test_param_binding(self, doc_model):
        rows = await redisvl_sql_query(
            doc_model,
            f"SELECT title FROM {doc_model.Meta.index_name} "
            "WHERE views >= :min_views ORDER BY views",
            params={"min_views": 7},
        )
        assert [row["title"] for row in rows] == ["gamma", "beta"]

    @requires_sql_redis
    @py_test_mark_asyncio
    async def test_explicit_index_is_adapted(self, doc_model):
        index = get_redisvl_index(doc_model)
        rows = await redisvl_sql_query(
            doc_model,
            f"SELECT title FROM {doc_model.Meta.index_name} WHERE views > 5",
            index=index,
        )
        assert {row["title"] for row in rows} == {"beta", "gamma"}

    @requires_sql_redis
    @py_test_mark_asyncio
    async def test_sql_redis_options(self, doc_model):
        # load_all FT.INFOs every index on the server. Concurrent xdist
        # workers may drop one mid-scan; sql-redis 0.7.x does not recognize
        # Redis 8's SEARCH_INDEX_NOT_FOUND, so retry that known race only.
        for attempt in range(5):
            try:
                rows = await redisvl_sql_query(
                    doc_model,
                    f"SELECT title FROM {doc_model.Meta.index_name}",
                    sql_redis_options={"schema_cache_strategy": "load_all"},
                )
                break
            except redis.ResponseError as exc:
                if "SEARCH_INDEX_NOT_FOUND" not in str(exc) or attempt == 4:
                    raise
                await asyncio.sleep(0.1)
        assert len(rows) == 3

    @py_test_mark_asyncio
    async def test_load_all_sizes_pool(self, redis):
        # Regression: load_all fans out one FT.INFO per server index; the
        # clone's pool must hold that burst (default is 100).
        from aredis_om.redisvl import _sql_client_pool_size

        assert await _sql_client_pool_size(redis, None) is None
        assert (
            await _sql_client_pool_size(redis, {"schema_cache_strategy": "lazy"})
            is None
        )
        size = await _sql_client_pool_size(redis, {"schema_cache_strategy": "load_all"})
        count = len(await redis.execute_command("FT._LIST"))
        assert size is not None
        assert size > count

    @pytest.mark.parametrize("conn_kwargs", CONNECTION_MATRIX)
    @requires_sql_redis
    @py_test_mark_asyncio
    async def test_connection_matrix(self, conn_kwargs, key_prefix):
        client = get_redis_connection(**conn_kwargs)
        model_cls = _make_doc(client, _unique_index(key_prefix))
        try:
            await _seed(model_cls)
            rows = await redisvl_sql_query(
                model_cls,
                f"SELECT title FROM {model_cls.Meta.index_name} "
                "WHERE views > 5 ORDER BY views DESC",
            )
            assert [row["title"] for row in rows] == ["beta", "gamma"]
        finally:
            await _drop(model_cls)

    @py_test_mark_asyncio
    async def test_default_index_name_needs_sql_identifier(self, redis, key_prefix):
        class Base(JsonModel):
            class Meta:
                global_key_prefix = key_prefix
                database = redis

        class PlainDoc(Base, index=True):
            title: str = Field(index=True)

        # Default index names contain ':' / '.', which SQL cannot parse.
        assert ":" in PlainDoc.Meta.index_name
        with pytest.raises(RedisModelError, match="SQL identifier"):
            await redisvl_sql_query(
                PlainDoc,
                f"SELECT title FROM {PlainDoc.Meta.index_name}",
            )

    @py_test_mark_asyncio
    async def test_missing_sql_redis_raises_helpful_error(self, doc_model, monkeypatch):
        real_import = builtins.__import__

        def no_sql_redis(name, *args, **kwargs):
            if name == "sql_redis" or name.startswith("sql_redis."):
                raise ImportError("no sql-redis")
            return real_import(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", no_sql_redis)
        with pytest.raises(ImportError, match="sql-redis"):
            await redisvl_sql_query(
                doc_model,
                f"SELECT title FROM {doc_model.Meta.index_name}",
            )


# ── resp2_client_for_model (SQL reply-shape adaptation) ─────────────────


class TestResp2Client:
    @pytest.mark.parametrize("decode", [True, False])
    def test_forces_resp2_and_preserves_decoding(self, redis, decode):
        client = get_redis_connection(protocol=3, decode_responses=decode)
        adapted = resp2_client_for_model(client=client)
        assert adapted is not client
        kwargs = adapted.connection_pool.connection_kwargs
        assert kwargs["protocol"] == 2
        assert kwargs["decode_responses"] == decode
        assert kwargs["host"] == client.connection_pool.connection_kwargs["host"]
        assert kwargs["port"] == client.connection_pool.connection_kwargs["port"]

    def test_unknown_client_returned_unchanged(self):
        class Exotic:
            pass

        client = Exotic()
        assert resp2_client_for_model(client=client) is client

    def test_cluster_client_rejected(self, monkeypatch):
        import aredis_om.ai._connection as conn_mod

        class FakeCluster:
            pass

        monkeypatch.setattr(conn_mod, "AsyncRedisCluster", FakeCluster)
        with pytest.raises(RedisModelError, match="Cluster"):
            resp2_client_for_model(client=FakeCluster())
