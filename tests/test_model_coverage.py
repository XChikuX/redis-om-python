# type: ignore
"""Integration coverage for query execution, cursors, and decode guards."""

import struct
from typing import List, Optional

import pytest
import pytest_asyncio

from aredis_om import (
    Field,
    HashModel,
    JsonModel,
    KNNExpression,
    Migrator,
    RedisModelError,
    VectorFieldOptions,
    get_redis_connection,
)
from aredis_om.lifecycle import aclose_client
from aredis_om.model.model import QuerySyntaxError
from aredis_om.util import ASYNC_MODE

from ._sync_redis import has_redisearch
from .conftest import py_test_mark_asyncio, redis_url

pytestmark = pytest.mark.skipif(not has_redisearch(), reason="requires RediSearch")


@pytest_asyncio.fixture
async def people(redis, key_prefix):
    class Person(HashModel, index=True):
        name: str = Field(index=True)
        age: int = Field(index=True, sortable=True)

        class Meta:
            global_key_prefix = key_prefix
            database = redis

    await Migrator().run()
    for i in range(5):
        await Person(name=f"p{i}", age=i).save()
    return Person


@py_test_mark_asyncio
async def test_find_query_update(people):
    await people.find(people.age == 1).update(age=10)

    updated = await people.find(people.age == 10).all()

    assert [p.name for p in updated] == ["p1"]


@py_test_mark_asyncio
async def test_find_query_update_unknown_field(people):
    with pytest.raises(QuerySyntaxError, match="does not exist"):
        await people.find(people.age == 1).update(nope=1)


@py_test_mark_asyncio
async def test_cursor_all_reads_every_page(people):
    cursor = await people.find().sort_by("age").iter_cursor(count=2)

    models = await cursor.all()

    assert len(models) == 5
    assert [m.age for m in models] == [0, 1, 2, 3, 4]


@py_test_mark_asyncio
async def test_iter_cursor_passes_sort_and_max_idle(people):
    cursor = await people.find().sort_by("-age").iter_cursor(count=2, max_idle=1000)

    assert len(await cursor.read()) == 2
    await cursor.close()


@py_test_mark_asyncio
async def test_find_query_aiter_uses_cache_and_executes(people):
    query = people.find()
    await query.execute()
    cached = [person async for person in query]

    fresh = [person async for person in people.find()]

    assert len(cached) == 5
    assert len(fresh) == 5


@py_test_mark_asyncio
async def test_get_item_reads_by_offset(people):
    second = await people.find().sort_by("age").get_item(1)

    assert second.age == 1


@py_test_mark_asyncio
async def test_get_item_uses_executed_cache(people):
    query = people.find().sort_by("age")
    await query.execute()

    assert (await query.get_item(0)).age == 0


@py_test_mark_asyncio
async def test_count_matches_returns_total(people):
    query = people.find(people.age >= 2)

    assert await query._count_matches(people.Meta.index_name) == 3


@py_test_mark_asyncio
async def test_get_many_with_pipeline_queues_commands(people):
    pks = [p.pk async for p in people.find().sort_by("age")]
    pipeline = people.db().pipeline(transaction=False)

    assert await people.get_many(pks, pipeline=pipeline) == []

    raw = await pipeline.execute()
    assert len(raw) == len(pks)


@py_test_mark_asyncio
async def test_get_many_skips_missing_documents(people):
    existing = await people.find(people.age == 0).first()

    docs = await people.get_many([existing.pk, "missing-pk"])

    assert [d.pk for d in docs] == [existing.pk]


@py_test_mark_asyncio
async def test_check_index_health_missing_index(key_prefix, redis):
    class Missing(HashModel, index=True):
        name: str = Field(index=True)

        class Meta:
            global_key_prefix = key_prefix
            database = redis
            index_name = f"{key_prefix}:missing-index"

    assert await Missing.check_index_health() is None


@py_test_mark_asyncio
@pytest.mark.skipif(not ASYNC_MODE, reason="[] is async-only")
async def test_getitem_rejects_async_usage(people):
    with pytest.raises(QuerySyntaxError, match="async code"):
        people.find()[0]


@pytest_asyncio.fixture
async def vectors(redis, key_prefix):
    class Doc(JsonModel, index=True):
        name: str = Field(index=True)
        age: int = Field(index=True, sortable=True)
        embedding: List[float] = Field(
            vector_options=VectorFieldOptions.flat(
                type=VectorFieldOptions.TYPE.FLOAT32,
                dimension=4,
                distance_metric=VectorFieldOptions.DISTANCE_METRIC.COSINE,
            )
        )

        class Meta:
            global_key_prefix = key_prefix
            database = redis

    await Migrator().run()
    for i in range(3):
        await Doc(name=f"v{i}", age=i, embedding=[float(i), 0.0, 0.0, 0.0]).save()
    return Doc


@py_test_mark_asyncio
async def test_knn_cursor_carries_params_and_sort(vectors):
    query = vectors.find(
        knn=KNNExpression(
            k=2,
            vector_field=vectors.embedding,
            reference_vector=struct.pack("<4f", 1.0, 0.0, 0.0, 0.0),
        )
    )
    cursor = await query.sort_by("age").iter_cursor(count=2, max_idle=1000)

    assert cursor.total is not None
    assert len(await cursor.read()) == 2
    await cursor.close()


@py_test_mark_asyncio
async def test_knn_execute_attaches_score(vectors):
    query = vectors.find(
        knn=KNNExpression(
            k=2,
            vector_field=vectors.embedding,
            reference_vector=struct.pack("<4f", 1.0, 0.0, 0.0, 0.0),
        )
    )

    results = await query.execute()

    assert len(results) == 2
    assert results[0]._embedding_score is not None


@pytest_asyncio.fixture
async def blob_doc(key_prefix):
    binary = get_redis_connection(decode_responses=False)

    class Doc(HashModel):
        content: str = Field(index=True)
        embedding: bytes = Field(
            vector_options=VectorFieldOptions.flat(
                type=VectorFieldOptions.TYPE.FLOAT16,
                dimension=4,
                distance_metric=VectorFieldOptions.DISTANCE_METRIC.COSINE,
            )
        )

        class Meta:
            global_key_prefix = key_prefix
            database = binary

    await Migrator().run()
    blob = b"\xde\xad\xbe\xef\x01\x02\x03\x04"
    doc = Doc(content="hello", embedding=blob)
    await doc.save()
    yield Doc, binary, doc.pk
    await aclose_client(binary)


def _decoded_twin():
    return get_redis_connection(url=redis_url())


@py_test_mark_asyncio
async def test_get_reports_decode_responses_misconfiguration(blob_doc):
    Doc, _binary, pk = blob_doc
    Doc.Meta.database = _decoded_twin()
    try:
        with pytest.raises(RedisModelError, match="decode_responses=True"):
            await Doc.get(pk)
    finally:
        await aclose_client(Doc.Meta.database)


@py_test_mark_asyncio
async def test_get_many_reports_decode_responses_misconfiguration(blob_doc):
    Doc, _binary, pk = blob_doc
    Doc.Meta.database = _decoded_twin()
    try:
        with pytest.raises(RedisModelError, match="get_many"):
            await Doc.get_many([pk])
    finally:
        await aclose_client(Doc.Meta.database)


@py_test_mark_asyncio
async def test_find_execute_reports_decode_responses_misconfiguration(blob_doc):
    Doc, _binary, _pk = blob_doc
    Doc.Meta.database = _decoded_twin()
    try:
        with pytest.raises(RedisModelError, match="FT.SEARCH"):
            await Doc.find().execute()
    finally:
        await aclose_client(Doc.Meta.database)


@py_test_mark_asyncio
async def test_hash_field_ttl_px_variants(people):
    person = await people.find(people.age == 0).first()

    assert await person.set_field_ttl("name", 100_000, px=True) == 1
    assert await person.get_field_ttl("name", px=True) > 0
    assert await person.get_field_expire_time("name", px=True) > 0
    assert await person.expire_fields(100_000, "name", "age", px=True) == [1, 1]


@py_test_mark_asyncio
async def test_hash_field_ttl_missing_field_branches(people):
    person = await people.find(people.age == 0).first()

    assert await person.get_and_delete_field("nope") is None
    assert await person.get_and_set_field_expiry("nope", 100) is None
    assert await person.set_fields_with_expiry(100) == 0


@py_test_mark_asyncio
async def test_hash_model_get_value_paths(redis, key_prefix):
    class Doc(JsonModel, index=True):
        name: Optional[str] = None
        tags: List[str] = Field(default=[])

        class Meta:
            global_key_prefix = key_prefix
            database = redis

    doc = Doc(tags=["a"])
    await doc.save()

    assert await Doc.get_value(doc.pk, "tags") == ["a"]
    assert await Doc.get_value(doc.pk, "name") is None
    with pytest.raises(QuerySyntaxError, match="not an embedded model"):
        await Doc.get_value(doc.pk, "name__inner")


@py_test_mark_asyncio
async def test_get_value_scalar_fallback(key_prefix):
    class FakeJson:
        async def get(self, key, path):
            return 5

    class FakeDb:
        def json(self):
            return FakeJson()

    class Doc(JsonModel):
        name: str

        class Meta:
            global_key_prefix = key_prefix
            database = FakeDb()

    assert await Doc.get_value("x", "name") == 5


@py_test_mark_asyncio
async def test_knn_count_matches_includes_params(vectors):
    query = vectors.find(
        knn=KNNExpression(
            k=2,
            vector_field=vectors.embedding,
            reference_vector=struct.pack("<4f", 1.0, 0.0, 0.0, 0.0),
        )
    )

    assert await query._count_matches(vectors.Meta.index_name) >= 0


@py_test_mark_asyncio
async def test_iter_cursor_falls_back_to_count_matches(vectors, monkeypatch):
    from aredis_om.model import model as model_module

    monkeypatch.setattr(
        model_module.FindQueryCursor,
        "_aggregate_total",
        staticmethod(lambda *a, **k: 0),
    )
    cursor = await vectors.find().iter_cursor(count=2)

    assert cursor.total == 3
    await cursor.close()


@py_test_mark_asyncio
async def test_hydrate_empty_search_result(blob_doc):
    Doc, _binary, _pk = blob_doc

    assert await Doc.find(Doc.content == "missing").execute() == []


@py_test_mark_asyncio
async def test_hash_field_ttl_at_px(people):
    import time

    person = await people.find(people.age == 0).first()

    assert await person.set_field_ttl_at("age", int(time.time()) + 1000, px=True) > 0


@py_test_mark_asyncio
async def test_get_value_returns_none_for_absent_field(redis, key_prefix):
    class Doc(JsonModel, index=True):
        name: Optional[str] = None
        tags: List[str] = Field(default=[])

        class Meta:
            global_key_prefix = key_prefix
            database = redis

    doc = Doc(tags=["a"])
    await doc.save()
    await redis.json().set(doc.key(), "$", {"tags": ["a"]})

    assert await Doc.get_value(doc.pk, "name") is None
