# type: ignore
"""Offline coverage for model helpers, query validation, and schema errors."""

import dataclasses
import datetime
import decimal
import functools
import logging
import uuid
from enum import Enum
from types import SimpleNamespace
from typing import Any, List, Literal, Optional, Set

import pytest

from aredis_om import (
    Coordinates,
    EmbeddedJsonModel,
    Field,
    HashModel,
    JsonModel,
    VectorFieldOptions,
)
import aredis_om.model.model as m
from aredis_om.connections import cursor_node_kwargs
from aredis_om.util import ASYNC_MODE


async def _run(fn, *args):
    return await fn(*args)


def run_sync(fn, *args):
    if ASYNC_MODE:
        import asyncio

        return asyncio.run(_run(fn, *args))
    return fn(*args)


class _Color(Enum):
    RED = "red"


class TestUtilityHelpers:
    def test_embedded_decorator_sets_meta_flag(self):
        class Doc(HashModel):
            name: str

        m.embedded(Doc)

        assert Doc.Meta.embedded is True

    def test_get_outer_type_without_args_returns_none(self):
        assert m.get_outer_type(SimpleNamespace(annotation=42)) is None

    def test_outer_type_or_annotation_rejects_opaque_annotation(self):
        with pytest.raises(AttributeError, match="could not extract"):
            m.outer_type_or_annotation(SimpleNamespace(annotation="opaque"))

    def test_verify_pipeline_response_mismatch(self):
        with pytest.raises(m.PipelineError, match="expected 2"):
            m.verify_pipeline_response(["a"], expected_responses=2)


class TestVectorPacking:
    def test_pack_rejects_unknown_type(self):
        with pytest.raises(ValueError, match="Unsupported vector type"):
            m._pack_vector([1.0], "NOPE", 1)

    def test_unpack_rejects_unknown_type(self):
        with pytest.raises(ValueError, match="Unsupported vector type"):
            m._unpack_vector(b"\x00", "NOPE", 1)

    def test_unpack_rejects_size_mismatch(self):
        with pytest.raises(ValueError, match="blob size mismatch"):
            m._unpack_vector(b"\x00", VectorFieldOptions.TYPE.FLOAT32, 1)


class TestDecodeRedisValue:
    def test_bytes_scalar_is_decoded(self):
        assert m.decode_redis_value(b"abc", "utf-8") == "abc"

    def test_undecodable_value_is_preserved(self):
        decoded = m.decode_redis_value({"k": b"\xff"}, "utf-8")

        assert decoded == {"k": b"\xff"}


class TestLegacyConverters:
    def test_dataclass_and_scalar_conversions(self):
        @dataclasses.dataclass
        class Point:
            x: int = 1

        assert m.convert_dataclasses_to_dicts(Point()) == {"x": 1}
        assert isinstance(m.convert_dataclasses_to_dicts(Coordinates(1.0, 2.0)), str)
        assert m.convert_dataclasses_to_dicts([Point()]) == [{"x": 1}]
        assert m.convert_dataclasses_to_dicts([1]) == [1]
        assert m.convert_dataclasses_to_dicts(frozenset({1})) == [1]
        assert m.convert_dataclasses_to_dicts(uuid.UUID(int=0)) == str(uuid.UUID(int=0))
        assert m.convert_dataclasses_to_dicts(_Color.RED) == "red"
        assert m.convert_dataclasses_to_dicts(decimal.Decimal("1.5")) == 1.5
        assert m.convert_dataclasses_to_dicts(object()).__class__ is object

    def test_base64_converter_non_dict_passthrough(self):
        assert m.convert_base64_to_bytes("abc", {}) == "abc"

    def test_base64_converter_invalid_value_is_preserved(self):
        fields = {"blob": SimpleNamespace(annotation=bytes)}

        assert m.convert_base64_to_bytes({"blob": "a"}, fields) == {"blob": "a"}

    def test_base64_converter_unknown_nested_dict_is_preserved(self):
        fields = {"data": SimpleNamespace(annotation=dict)}

        assert m.convert_base64_to_bytes({"data": {"a": "b"}}, fields) == {
            "data": {"a": "b"}
        }

    def test_timestamp_converter_unknown_shapes(self):
        fields = {"when": SimpleNamespace(annotation=datetime.datetime)}

        assert m.convert_timestamp_to_datetime({"other": {"n": 1}}, fields) == {
            "other": {"n": 1}
        }
        assert m.convert_timestamp_to_datetime({"plain": 1}, fields) == {"plain": 1}
        assert m.convert_timestamp_to_datetime([1], fields) == [1]

    def test_timestamp_converter_list_of_scalars(self):
        fields = {"nums": SimpleNamespace(annotation=List[int])}

        assert m.convert_timestamp_to_datetime({"nums": [1, 2]}, fields) == {
            "nums": [1, 2]
        }


class TestConversionPlans:
    def test_missing_annotation_returns_none(self):
        assert (
            m._resolve_field_type_for_conversion(SimpleNamespace(annotation=None))
            is None
        )

    def test_is_hash_model_with_non_class(self):
        assert m._is_hash_model(42) is False

    def test_build_conversion_plan_is_cached(self):
        class Doc(HashModel):
            name: str

        first = m.build_conversion_plan(Doc)
        second = m.build_conversion_plan(Doc)

        assert first is second

    def test_save_convert_value_passthrough_kinds(self):
        datetime_plan = m._FieldPlan(kind=m._KIND_DATETIME)
        assert m._save_convert_value(datetime_plan, "not-a-date") == "not-a-date"

        raw_vector = m._FieldPlan(kind=m._KIND_VECTOR_RAW_BYTES)
        assert m._save_convert_value(raw_vector, b"blob") == b"blob"

        float_vector = m._FieldPlan(kind=m._KIND_VECTOR_LIST_FLOAT)
        assert m._save_convert_value(float_vector, "nope") == "nope"
        assert m._save_convert_value(float_vector, [1.0]) == [1.0]

        dataclass_plan = m._FieldPlan(kind=m._KIND_DATACLASS)

        @dataclasses.dataclass
        class Point:
            x: int = 1

        assert (
            m._save_convert_value(dataclass_plan, Coordinates(1.0, 2.0)).count(",") == 1
        )
        assert m._save_convert_value(dataclass_plan, Point()) == {"x": 1}

    def test_save_convert_aware_datetime_in_list(self):
        plan = m._FieldPlan(kind=m._KIND_DATETIME_LIST, target_type=datetime.datetime)
        aware = datetime.datetime(2024, 1, 1, tzinfo=datetime.timezone.utc)

        converted = m._save_convert_value(plan, [aware])

        assert isinstance(converted[0], float)

    def test_load_convert_vector_passthrough(self):
        plan = m._FieldPlan(kind=m._KIND_VECTOR_LIST_FLOAT)
        assert m._load_convert_scalar(plan, [1.0]) == [1.0]
        assert m._load_convert_scalar(plan, b"\x00\x00") == b"\x00\x00"


class TestStripEmbeddedPks:
    def test_non_dict_passthrough(self):
        assert m.strip_null_embedded_pks(HashModel, "x") == "x"

    def test_embedded_hash_model_drops_null_pk(self):
        class Item(HashModel):
            name: str = Field(index=True)

            class Meta:
                embedded = True

        assert m.strip_null_embedded_pks(Item, {"name": "a", "pk": None}) == {
            "name": "a"
        }

    def test_parent_drops_null_pk_of_embedded_field(self):
        class Item(HashModel):
            name: str = Field(index=True)

            class Meta:
                embedded = True

        class Wrapper(JsonModel):
            item: Item = Field(index=True)

        assert m.strip_null_embedded_pks(
            Wrapper, {"item": {"name": "a", "pk": None}}
        ) == {"item": {"name": "a"}}


class TestVectFieldOptions:
    def test_svs_rejects_unsupported_type(self):
        with pytest.raises(ValueError, match="SVS-VAMANA supports only"):
            VectorFieldOptions.svs(
                type=VectorFieldOptions.TYPE.INT8,
                dimension=4,
                distance_metric=VectorFieldOptions.DISTANCE_METRIC.COSINE,
            )

    def test_svs_accepts_compression(self):
        options = VectorFieldOptions.svs(
            type=VectorFieldOptions.TYPE.FLOAT16,
            dimension=4,
            distance_metric=VectorFieldOptions.DISTANCE_METRIC.COSINE,
            compression="LVQ4",
        )

        assert options.compression == "LVQ4"


class TestHashSchema:
    def test_bare_list_field_is_skipped(self):
        class Doc(HashModel, index=True):
            tags: list = Field(default=[], index=True)

        assert "tags" not in Doc.redisearch_schema()

    def test_date_field_is_numeric(self):
        class Doc(HashModel, index=True):
            day: datetime.date = Field(index=True)

        assert "day NUMERIC" in Doc.redisearch_schema()

    def test_hash_model_rejects_list_annotation(self):
        with pytest.raises(m.RedisModelError, match="cannot index set, list"):

            class Doc(HashModel):
                tags: List[str] = Field(index=True)

    def test_hash_model_rejects_embedded_model_annotation(self):
        class Item(HashModel):
            name: str

        with pytest.raises(m.RedisModelError, match="cannot index embedded model"):

            class Doc(HashModel):
                item: Item = Field(index=True)

    def test_hash_model_rejects_dataclass_annotation(self):
        @dataclasses.dataclass
        class Point:
            x: int = 1

        with pytest.raises(m.RedisModelError, match="cannot index dataclass"):

            class Doc(HashModel):
                point: Point = Field(index=True)


class TestJsonSchema:
    def test_sortable_bool(self):
        class Doc(JsonModel, index=True):
            flag: bool = Field(index=True, sortable=True)

        assert "flag AS flag TAG SORTABLE" in Doc.redisearch_schema()

    def test_sortable_geo(self):
        class Doc(JsonModel, index=True):
            coords: Coordinates = Field(index=True, sortable=True)

        assert "coords AS coords GEO SORTABLE" in Doc.redisearch_schema()

    def test_sortable_full_text(self):
        class Doc(JsonModel, index=True):
            title: str = Field(index=True, full_text_search=True, sortable=True)

        assert "title_fts TEXT SORTABLE" in Doc.redisearch_schema()

    def test_full_text_cannot_be_case_sensitive(self):
        with pytest.raises(m.RedisModelError, match="cannot be case-sensitive"):

            class Doc(JsonModel, index=True):
                title: str = Field(
                    index=True, full_text_search=True, case_sensitive=True
                )

    def test_list_cannot_be_case_sensitive_and_full_text(self):
        with pytest.raises(m.RedisModelError, match="case-sensitive and"):

            class Doc(JsonModel, index=True):
                tags: List[str] = Field(
                    index=True, case_sensitive=True, full_text_search=True
                )

    def test_case_sensitive_list_is_tagged(self):
        class Doc(JsonModel, index=True):
            tags: List[str] = Field(index=True, case_sensitive=True)

        assert "CASESENSITIVE" in Doc.redisearch_schema()

    def test_sortable_fallback_type(self):
        class Doc(JsonModel, index=True):
            anything: Any = Field(index=True, sortable=True)

        assert (
            "anything AS anything TAG SEPARATOR | SORTABLE" in Doc.redisearch_schema()
        )

    def test_literal_field_resolves_to_str(self):
        class Doc(JsonModel, index=True):
            status: Literal["a", "b"] = Field(index=True)

        assert "status AS status TAG" in Doc.redisearch_schema()

    def test_sortable_list_raises(self):
        with pytest.raises(m.RedisModelError, match="cannot be.*sortable"):

            class Doc(JsonModel, index=True):
                tags: List[str] = Field(index=True, sortable=True)


class TestQueryValidation:
    @pytest.fixture
    def model(self):
        class Item(EmbeddedJsonModel, index=True):
            sku: str = Field(index=True, alias="item_sku")
            qty: int = Field(index=True)

        class Doc(JsonModel, index=True):
            name: str = Field(index=True)
            title: str = Field(index=True, full_text_search=True)
            tag: str = Field(index=True, separator=";")
            coords: Coordinates = Field(index=True)
            items: List[Item] = Field(index=True)
            labels: Set[str] = Field(index=True)
            embedding: List[float] = Field(
                index=True,
                vector_options=VectorFieldOptions.flat(
                    type=VectorFieldOptions.TYPE.FLOAT32,
                    dimension=2,
                    distance_metric=VectorFieldOptions.DISTANCE_METRIC.COSINE,
                ),
            )

        return Doc

    def test_geo_requires_geo_filter(self, model):
        with pytest.raises(m.QuerySyntaxError, match="GeoFilter"):
            model.find(model.coords == "1,2").query

    def test_separator_only_tag_is_dropped(self, model, caplog):
        caplog.set_level(logging.WARNING, logger=m.log.name)

        assert model.find(model.tag == ";").query == ""
        assert "used internally" in caplog.text

    def test_unindexed_field_raises(self):
        class Doc(JsonModel):
            name: str

        with pytest.raises(m.QueryNotSupportedError, match="isn't indexed"):
            Doc.find(Doc.name == "x").query

    def test_unsupported_container_type(self, model):
        with pytest.raises(m.QuerySyntaxError, match="Only lists and tuples"):
            model.find(model.labels == "x").query

    def test_expression_left_must_be_a_field(self, model):
        expression = m.Expression(
            left="bogus", op=m.Operators.EQ, right="x", parents=[]
        )

        with pytest.raises(m.QueryNotSupportedError, match="E7"):
            m.FindQuery.resolve_redisearch_query(expression, model)

    def test_combining_requires_and_or(self, model):
        left = m.Expression(
            left=SimpleNamespace(
                name="name",
                annotation=str,
                field_info=model.model_fields["name"],
            ),
            op=m.Operators.EQ,
            right="a",
            parents=[],
        )
        expression = m.Expression(left=left, op=m.Operators.EQ, right=left, parents=[])

        with pytest.raises(m.QueryNotSupportedError, match="E8"):
            m.FindQuery.resolve_redisearch_query(expression, model)

    def test_negating_all_results_is_rejected(self, model):
        expr = m.NegatedExpression(
            expression=m.Expression(
                left=None, right=None, op=m.Operators.ALL, parents=[]
            )
        )

        with pytest.raises(m.QueryNotSupportedError, match="negate a query for all"):
            m.FindQuery.resolve_redisearch_query(expr, model)

    def test_field_to_field_comparison_is_rejected(self, model):
        left = SimpleNamespace(
            name="name", annotation=str, field_info=model.model_fields["name"]
        )
        right = SimpleNamespace(
            name="tag", annotation=str, field_info=model.model_fields["tag"]
        )
        expression = m.Expression(left=left, op=m.Operators.EQ, right=right, parents=[])

        with pytest.raises(m.QueryNotSupportedError, match="Comparing fields"):
            m.FindQuery.resolve_redisearch_query(expression, model)

    def test_embedded_alias_is_resolved(self, model):
        assert (
            "@items_sku:{abc}" in model.find(model.items == {"item_sku": "abc"}).query
        )

    def test_embedded_unknown_field_is_rejected(self, model):
        with pytest.raises(m.QuerySyntaxError, match="not defined on embedded"):
            model.find(model.items == {"nope": "abc"}).query

    def test_embedded_empty_criteria_is_rejected(self, model):
        with pytest.raises(m.QuerySyntaxError, match="No indexed fields"):
            model.find(model.items == {"pk": "x"}).query

    def test_embedded_empty_list_is_rejected(self, model):
        with pytest.raises(m.QuerySyntaxError, match="empty list"):
            model.find(model.items << []).query

    def test_embedded_normalization_returns_none(self, model):
        query = model.find()
        field = model.model_fields["items"]

        assert query.resolve_embedded_model_container_query(field, "nope", []) is None

    def test_bare_container_has_no_embedded_class(self, model):
        field = SimpleNamespace(annotation=List, alias="items")

        assert model.find()._get_embedded_model_class(field) is None

    def test_expand_tag_value_sequence_and_scalar(self):
        assert m.FindQuery.expand_tag_value([b"a", "b"]).startswith("YQ")
        assert isinstance(m.FindQuery.expand_tag_value(object()), str)

    def test_sort_field_unwraps_model_list(self, model):
        assert model.find().resolve_sort_field("items.qty")[0] == "items_qty"

    def test_sort_field_rejects_non_model_path(self, model):
        with pytest.raises(m.QueryNotSupportedError, match="does not exist"):
            model.find().resolve_sort_field("name.inner")

    def test_knn_score_field_is_sortable(self, model):
        knn = m.KNNExpression(
            k=1,
            vector_field=model.model_fields["embedding"],
            reference_vector=b"\x00\x00\x00\x00\x00\x00\x00\x00",
            score_field="my_score",
        )
        query = model.find(knn=knn)

        assert query.validate_sort_fields(["-my_score"]) == ["-my_score"]

    def test_aggregate_total_on_bad_reply(self):
        assert m.FindQueryCursor._aggregate_total(object()) == 0


class TestExtractKey:
    def test_extra_attributes(self):
        row = {"extra_attributes": {"__key": b"doc:1"}}

        assert m.FindQueryCursor._extract_key(row) == "doc:1"

    def test_values_pairs(self):
        row = {"values": ["name", "x", "__key", b"doc:2"]}

        assert m.FindQueryCursor._extract_key(row) == "doc:2"

    def test_values_without_key(self):
        assert m.FindQueryCursor._extract_key({"values": ["name"]}) is None

    def test_empty_dict(self):
        assert m.FindQueryCursor._extract_key({}) is None

    def test_non_dict_delegates(self):
        assert m.FindQueryCursor._extract_key(["__key", "doc:3"]) == "doc:3"


class TestModelDumpExclude:
    def test_embedded_hash_model_excludes_null_pk(self):
        class Item(HashModel):
            name: str

            class Meta:
                embedded = True

        item = Item(name="a")

        assert item._model_dump_exclude(None) == {"pk"}
        assert item._model_dump_exclude({"name"}) == {"name", "pk"}
        assert item._model_dump_exclude({"name": True}) == {"name": True, "pk": True}

    def test_embedded_json_model_excludes_pk_from_dump(self):
        class Item(EmbeddedJsonModel):
            name: str

        item = Item(name="a")

        assert "pk" not in item.model_dump()
        assert "pk" not in item.model_dump(exclude={"name"})
        assert "pk" not in item.model_dump(exclude={"name": True})

    def test_model_ordering_and_key(self):
        class Doc(HashModel):
            seq: int = Field(primary_key=True, index=True)

        a = Doc(seq=1)
        b = Doc(seq=2)

        assert a < b
        assert a.key().endswith(":1")


class TestAbstractMethods:
    def _raises_not_implemented(self, call):
        if ASYNC_MODE:

            async def go():
                with pytest.raises(NotImplementedError):
                    await call()

            run_sync(go)
        else:
            with pytest.raises(NotImplementedError):
                call()

    def test_base_get_raises(self):
        self._raises_not_implemented(lambda: m.RedisModel.get("x"))

    def test_base_redisearch_schema_raises(self):
        with pytest.raises(NotImplementedError):
            m.RedisModel.redisearch_schema()

    def test_instance_methods_raise(self):
        class Doc(HashModel):
            name: str

        doc = Doc(name="x")

        self._raises_not_implemented(lambda: m.RedisModel.update(doc, name="y"))
        self._raises_not_implemented(lambda: m.RedisModel.save(doc))


class TestCheckIndexHealth:
    @pytest.fixture
    def model(self):
        class Doc(HashModel, index=True):
            name: str = Field(index=True)

            class Meta:
                database = object()
                index_name = "unit_health"

        return Doc

    def test_missing_index_returns_none(self, model, monkeypatch):
        async def boom(*args):
            raise m.ResponseError("no index")

        monkeypatch.setattr(m, "ft_info", boom)

        assert run_sync(model.check_index_health) is None

    def test_non_numeric_failure_count_defaults_to_zero(self, model, monkeypatch):
        async def info(*args):
            return {
                "index_name": "unit_health",
                "hash_indexing_failures": "oops",
            }

        monkeypatch.setattr(m, "ft_info", info)

        health = run_sync(model.check_index_health)

        assert health["indexing_failures"] == 0

    def test_error_details_are_stringified(self, model, monkeypatch, caplog):
        caplog.set_level(logging.WARNING, logger=m.log.name)

        async def info(*args):
            return {
                "hash_indexing_failures": 2,
                "last indexing error": {"nested": ["value"]},
                "last indexing error key": "doc:9",
            }

        monkeypatch.setattr(m, "ft_info", info)

        health = run_sync(model.check_index_health)

        assert health["indexing_failures"] == 2
        assert "doc:9" in caplog.text


class FakeDB:
    def __init__(self, result):
        self.result = result
        self.calls = []

    async def execute_command(self, *args):
        self.calls.append(list(args))
        return self.result


class TestCursorTokens:
    @pytest.fixture
    def model(self):
        class Doc(HashModel, index=True):
            name: str = Field(index=True)

            class Meta:
                index_name = "unit_cursor"

        return Doc

    def test_unsigned_token_round_trip(self, model):
        cursor = m.FindQueryCursor(model, "unit_cursor", 7, 5)
        token = cursor.token()

        restored = m.FindQueryCursor.from_token(model, token)

        assert restored.cursor_id == 7
        assert restored.count == 5

    def test_signed_token_round_trip(self, model):
        cursor = m.FindQueryCursor(model, "unit_cursor", 7, 5)
        token = cursor.token(secret="s3cret")

        restored = m.FindQueryCursor.from_token(model, token, secret="s3cret")

        assert restored.cursor_id == 7

    def test_signed_token_without_secret_is_rejected(self, model):
        token = m.FindQueryCursor(model, "unit_cursor", 1, 1).token(secret="s")

        with pytest.raises(ValueError, match="appears to be signed"):
            m.FindQueryCursor.from_token(model, token)

    def test_secret_requires_signed_token(self, model):
        token = m.FindQueryCursor(model, "unit_cursor", 1, 1).token()

        with pytest.raises(ValueError, match="Invalid cursor token format"):
            m.FindQueryCursor.from_token(model, token, secret="s")

    def test_tampered_signature_is_rejected(self, model):
        token = m.FindQueryCursor(model, "unit_cursor", 1, 1).token(secret="s")
        body, _ = token.split(".")
        forged = f"{body}.{body}"

        with pytest.raises(ValueError, match="signature is invalid"):
            m.FindQueryCursor.from_token(model, forged, secret="s")

    def test_index_mismatch_is_rejected(self, model):
        class Other(HashModel, index=True):
            name: str = Field(index=True)

            class Meta:
                index_name = "other_index"

        token = m.FindQueryCursor(model, "unit_cursor", 1, 1).token()

        with pytest.raises(ValueError, match="index mismatch"):
            m.FindQueryCursor.from_token(Other, token)


class _FakeNode:
    def __init__(self, name):
        self.name = name


class _FakeClusterDB:
    def __init__(self, known=(), default="n1", reply=None):
        self._known = {name: _FakeNode(name) for name in known}
        self._default = self._known.get(default)
        self.reply = reply
        self.calls = []

    def get_primaries(self):
        return list(self._known.values())

    def get_nodes(self):
        return list(self._known.values())

    def get_default_node(self):
        return self._default

    def get_node(self, node_name):
        return self._known.get(node_name)

    async def execute_command(self, *args, **kwargs):
        self.calls.append((args, kwargs))
        return self.reply


class TestCursorNodePinning:
    @pytest.fixture
    def model(self):
        class Doc(HashModel, index=True):
            name: str = Field(index=True)

            class Meta:
                index_name = "unit_pin"

        return Doc

    def test_standalone_client_gets_no_target(self):
        assert run_sync(cursor_node_kwargs, object()) == {}
        assert run_sync(cursor_node_kwargs, FakeDB(None)) == {}

    def test_cluster_default_node_is_pinned(self):
        db = _FakeClusterDB(known=("n1", "n2", "n3"), default="n2")

        kwargs = run_sync(cursor_node_kwargs, db)

        assert [n.name for n in kwargs["target_nodes"]] == ["n2"]

    def test_known_node_is_resolved_by_name(self):
        db = _FakeClusterDB(known=("n1", "n2", "n3"), default="n1")

        kwargs = run_sync(cursor_node_kwargs, db, "n3")

        assert [n.name for n in kwargs["target_nodes"]] == ["n3"]

    def test_unknown_node_falls_back_to_default(self):
        db = _FakeClusterDB(known=("n1", "n2"), default="n2")

        kwargs = run_sync(cursor_node_kwargs, db, "gone:9999")

        assert [n.name for n in kwargs["target_nodes"]] == ["n2"]

    def test_cold_client_is_initialised_before_pinning(self):
        calls = []

        class ColdDb(_FakeClusterDB):
            async def initialize(self):
                calls.append("initialize")
                self._default = self._known["n1"]

        db = ColdDb(known=("n1",), default="n1")
        db._default = None

        kwargs = run_sync(cursor_node_kwargs, db)

        assert calls == ["initialize"]
        assert [n.name for n in kwargs["target_nodes"]] == ["n1"]

    def test_token_carries_node_and_restores_it(self, model):
        cursor = m.FindQueryCursor(model, "unit_pin", 7, 5, node="n3")

        for secret in (None, "s3cret"):
            token = cursor.token(secret=secret)
            restored = m.FindQueryCursor.from_token(model, token, secret=secret)

            assert restored.node == "n3"
            assert restored.cursor_id == 7

    def test_standalone_token_has_no_node_key(self, model):
        import base64
        import json

        token = m.FindQueryCursor(model, "unit_pin", 7, 5).token()
        payload = json.loads(base64.urlsafe_b64decode(token + "=="))

        assert "node" not in payload

    def test_legacy_token_without_node_still_restores(self, model):
        import base64

        body = (
            base64.urlsafe_b64encode(
                b'{"index_name":"unit_pin","cursor_id":7,"count":5}'
            )
            .decode()
            .rstrip("=")
        )

        restored = m.FindQueryCursor.from_token(model, body)

        assert restored.node is None
        assert restored.cursor_id == 7

    def test_read_targets_the_creating_node(self, model):
        db = _FakeClusterDB(
            known=("n1", "n2"),
            reply=[{"total_results": 0, "results": []}, 0],
        )
        model.Meta.database = db
        cursor = m.FindQueryCursor(model, "unit_pin", 7, 5, node="n2")

        assert run_sync(cursor.read) == []

        args, kwargs = db.calls[0]
        assert args[:5] == ("FT.CURSOR", "READ", "unit_pin", 7, "COUNT")
        assert [n.name for n in kwargs["target_nodes"]] == ["n2"]
        assert cursor.cursor_id == 0

    def test_close_targets_the_creating_node(self, model):
        db = _FakeClusterDB(known=("n1", "n2"), default="n1")
        model.Meta.database = db
        cursor = m.FindQueryCursor(model, "unit_pin", 7, 5, node="n2")

        run_sync(cursor.close)

        args, kwargs = db.calls[0]
        assert args == ("FT.CURSOR", "DEL", "unit_pin", 7)
        assert [n.name for n in kwargs["target_nodes"]] == ["n2"]
        assert cursor.cursor_id == 0
        assert cursor.exhausted

    def test_read_without_a_node_uses_the_default_node(self, model):
        db = _FakeClusterDB(
            known=("n1", "n2"),
            default="n2",
            reply=[{"total_results": 0, "results": []}, 0],
        )
        model.Meta.database = db
        cursor = m.FindQueryCursor(model, "unit_pin", 7, 5)

        run_sync(cursor.read)

        _, kwargs = db.calls[0]
        assert [n.name for n in kwargs["target_nodes"]] == ["n2"]


class TestFromRedis:
    @pytest.fixture
    def model(self):
        class Doc(JsonModel, index=True):
            name: str = Field(index=True)
            emb_score: Optional[float] = Field(default=None, index=False)

        return Doc

    def test_resp3_skips_non_dict_entries(self, model):
        assert model.from_redis({"results": ["nope"]}, protocol=3) == []

    def test_resp3_entry_without_fields_is_skipped(self, model):
        assert model.from_redis({"results": [{}]}, protocol=3) == []

    def test_resp3_values_pairs_and_score(self, model):
        payload = {
            "results": [
                {
                    "values": [
                        ["$", '{"name": "a"}'],
                        ["emb_score", "0.5"],
                    ]
                }
            ]
        }

        docs = model.from_redis(payload, protocol=3)

        assert docs[0].name == "a"
        assert docs[0].emb_score == 0.5

    def test_resp2_none_content_is_skipped(self, model):
        assert model.from_redis([1, "doc:1", None], protocol=2) == []

    def test_resp2_json_score_fields(self, model):
        payload = [
            1,
            "doc:1",
            ["$", '{"name": "a"}', "__emb_score", "0.25", "emb_score", "0.5"],
        ]

        docs = model.from_redis(payload, protocol=2)

        assert docs[0]._emb_score == 0.25
        assert docs[0].emb_score == 0.5


class TestQueryExecutionGuards:
    @pytest.fixture
    def model(self):
        class Doc(HashModel, index=True):
            name: str = Field(index=True)

            class Meta:
                index_name = "unit_guard"

        Doc.Meta.database = FakeDB([1, ["bad"]])
        return Doc

    def test_execute_without_search_module(self, model, monkeypatch):
        async def no_redisearch(*args):
            return False

        monkeypatch.setattr(m, "has_redisearch", no_redisearch)

        with pytest.raises(m.RedisModelError, match="does not have either"):
            run_sync(model.find().execute)

    def test_cluster_cursor_recounts_and_pins_the_aggregate(self, monkeypatch):
        async def yes(*args):
            return True

        async def health(self):
            return {}

        raw = [
            {"total_results": 16, "results": [{"extra_attributes": {"__key": "d:1"}}]},
            99,
        ]
        db = _FakeClusterDB(known=("n1", "n2"), reply=raw)

        class Doc(HashModel, index=True):
            name: str = Field(index=True)

            class Meta:
                index_name = "unit_recount"
                database = db

        async def no_rows(cls, pks, pipeline=None):
            return []

        async def count(self, index_name):
            return 25

        monkeypatch.setattr(m, "has_redisearch", yes)
        monkeypatch.setattr(m, "check_cluster_bus_protection", health)
        monkeypatch.setattr(Doc, "check_index_health", classmethod(health))
        monkeypatch.setattr(Doc, "get_many", classmethod(no_rows))
        monkeypatch.setattr(m.FindQuery, "_count_matches", count)

        cursor = run_sync(functools.partial(Doc.find().iter_cursor, count=10))

        assert cursor.total == 25
        assert cursor.node == "n1"
        args, kwargs = db.calls[0]
        assert args[0] == "FT.AGGREGATE"
        assert [n.name for n in kwargs["target_nodes"]] == ["n1"]

    def test_iter_cursor_without_search_module(self, model, monkeypatch):
        async def no_redisearch(*args):
            return False

        monkeypatch.setattr(m, "has_redisearch", no_redisearch)

        with pytest.raises(m.RedisModelError, match="does not have either"):
            run_sync(model.find().iter_cursor)

    def test_aggregate_ct_bad_rows_return_zero(self, model):
        assert run_sync(model.find().aggregate_ct) == 0


class TestSmallBranches:
    def test_get_outer_type_compat_attribute(self):
        assert m.get_outer_type(SimpleNamespace(outer_type_=int)) is int

    def test_validate_model_fields_unknown_top_level(self):
        class Doc(HashModel):
            name: str

        with pytest.raises(m.QuerySyntaxError, match="does not exist"):
            m.validate_model_fields(Doc, {"nope": 1})

    def test_validate_model_fields_unknown_nested(self):
        class Doc(HashModel):
            name: str

        with pytest.raises(m.QuerySyntaxError, match="does not exist"):
            m.validate_model_fields(Doc, {"nope__inner": 1})

    def test_datetime_converter_passthrough(self):
        assert m.convert_datetime_to_timestamp("x") == "x"

    def test_empty_string_converter_non_dict(self):
        assert m.convert_empty_strings_to_none("x", {}) == "x"

    def test_base64_converter_list_of_models(self):
        class Inner(HashModel):
            blob: bytes

        fields = {"items": SimpleNamespace(annotation=List[Inner])}

        decoded = m.convert_base64_to_bytes({"items": [{"blob": "AAE="}]}, fields)

        assert decoded == {"items": [{"blob": b"\x00\x01"}]}

    def test_base64_converter_list_without_inner_type(self):
        fields = {"items": SimpleNamespace(annotation=List)}

        assert m.convert_base64_to_bytes({"items": ["a"]}, fields) == {"items": ["a"]}

    def test_base64_converter_unknown_list_inner_type(self):
        fields = {"items": SimpleNamespace(annotation=List[int])}

        assert m.convert_base64_to_bytes({"items": [1]}, fields) == {"items": [1]}

    def test_base64_converter_unrelated_field(self):
        assert m.convert_base64_to_bytes({"other": "a"}, {}) == {"other": "a"}

    def test_sort_resolvers_return_none_without_fields(self):
        class Doc(JsonModel, index=True):
            name: str = Field(index=True)

        query = Doc.find()

        assert query.resolve_redisearch_sort_fields() is None
        assert query.resolve_redisearch_aggregate_sort_fields() is None

    def test_apply_field_metadata_fills_defaults(self):
        target = SimpleNamespace()

        m._apply_redis_om_field_metadata(target)

        assert target.primary_key is False

    def test_knn_score_field_from_name_attribute(self):
        class Doc(JsonModel, index=True):
            emb: List[float] = Field(
                vector_options=VectorFieldOptions.flat(
                    type=VectorFieldOptions.TYPE.FLOAT32,
                    dimension=2,
                    distance_metric=VectorFieldOptions.DISTANCE_METRIC.COSINE,
                )
            )

        knn = m.KNNExpression(
            1, Doc.model_fields["emb"], b"\x00" * 8, SimpleNamespace(name="s")
        )

        assert knn.score_field == "s"

    def test_primary_key_field_resolves_to_tag(self):
        class Doc(HashModel):
            seq: int = Field(primary_key=True)

        assert (
            m.FindQuery.resolve_field_type(Doc.model_fields["seq"], m.Operators.EQ)
            is m.RediSearchFieldTypes.TAG
        )

    def test_like_requires_full_text(self):
        class Doc(JsonModel, index=True):
            name: str = Field(index=True)

        expression = m.Expression(
            left=SimpleNamespace(
                name="name",
                alias="name",
                annotation=str,
                field_info=Doc.model_fields["name"],
            ),
            op=m.Operators.LIKE,
            right="x",
            parents=[],
        )

        with pytest.raises(m.QuerySyntaxError, match="E3"):
            m.FindQuery.resolve_redisearch_query(expression, Doc)

    def test_embedded_class_lookup_handles_non_class_inner(self):
        field = SimpleNamespace(annotation=List[Literal["a"]], alias="x")

        assert m.FindQuery._get_embedded_model_class(field) is None

    def test_nested_dataclass_plan_marks_dataclass_save(self):
        class Loc(EmbeddedJsonModel):
            coords: Coordinates

        class Doc(JsonModel):
            locs: List[Loc] = Field(default=[])

        plan = m.build_conversion_plan(Doc)

        assert plan.needs_dataclass_save is True

    def test_find_first_nonempty_value_skips_non_dict(self):
        assert (
            m.RedisModel._find_first_nonempty_value("not-a-dict", {"k": 1}, keys=("k",))
            == 1
        )

    def test_from_redis_keeps_non_string_values(self):
        class Doc(JsonModel, index=True):
            age: int = Field(index=True)

        docs = Doc.from_redis([1, "doc:1", ["age", 5]], protocol=2)

        assert docs[0].age == 5

    def test_base_get_many_raises(self):
        self._base_async_raises(lambda: m.RedisModel.get_many([]))

    def _base_async_raises(self, call):
        if ASYNC_MODE:

            async def go():
                with pytest.raises(NotImplementedError):
                    await call()

            run_sync(go)
        else:
            with pytest.raises(NotImplementedError):
                call()

    def test_literal_primary_key_schema(self):
        class Doc(HashModel, index=True):
            code: Literal["a", "b"] = Field(primary_key=True)

        assert "code TAG SEPARATOR |" in Doc.redisearch_schema()

    def test_extract_field_info_variants(self):
        class Doc(JsonModel, index=True):
            name: str = Field(index=True)

        field = Doc.model_fields["name"]

        assert (
            m.JsonModel._extract_field_info(SimpleNamespace(field_info=field)) is field
        )
        assert (
            m.JsonModel._extract_field_info(SimpleNamespace(metadata=[field])) is field
        )


class TestRemainingBranches:
    def test_datetime_converter_aware_datetime(self):
        aware = datetime.datetime(2024, 1, 1, tzinfo=datetime.timezone.utc)

        assert m.convert_datetime_to_timestamp(aware) == aware.timestamp()

    def test_cached_query_properties(self):
        class Doc(JsonModel, index=True):
            name: str = Field(index=True)

        query = Doc.find(Doc.name == "a")

        assert query.query is query.query
        assert query.expression is query.expression
        assert query.pagination is query.pagination

    def test_field_info_left_branch_renders_alias(self):
        class Doc(JsonModel, index=True):
            name: str = Field(index=True, alias="nm")

        expression = m.Expression(
            left=Doc.model_fields["name"], op=m.Operators.EQ, right="x", parents=[]
        )

        assert m.FindQuery.resolve_redisearch_query(expression, Doc) == "@nm:{x}"

    def test_field_info_left_branch_rejects_unindexed(self):
        class Doc(JsonModel):
            name: str = Field(alias="nm")

        expression = m.Expression(
            left=Doc.model_fields["name"], op=m.Operators.EQ, right="x", parents=[]
        )

        with pytest.raises(m.QueryNotSupportedError, match="isn't indexed"):
            m.FindQuery.resolve_redisearch_query(expression, Doc)

    def test_aggregate_rows_resp2_shape_is_sliced(self):
        class Doc(HashModel, index=True):
            name: str = Field(index=True)

        result = run_sync(
            m.FindQueryCursor._models_from_aggregate_result,
            Doc,
            [3, ["a", "b"]],
        )

        assert result == []

    def test_relationship_info(self):
        info = m.RelationshipInfo(back_populates="x", link_model=int)

        assert info.back_populates == "x"
        assert info.link_model is int

    def test_outer_type_compat_attribute(self):
        assert m.outer_type_or_annotation(SimpleNamespace(outer_type_=int)) is int

    def test_embedded_model_post_init_clears_proxy_pk(self):
        class Item(EmbeddedJsonModel):
            name: str

        proxy = m.ExpressionProxy(m.JsonModel.model_fields["pk"], [])
        item = Item.model_construct(name="a", pk=proxy)

        assert item.pk is None

    def test_key_falls_back_to_primary_key_name(self):
        class Doc(HashModel):
            seq: int = Field(primary_key=True)

        doc = Doc(seq=3)
        Doc._meta.primary_key = m.PrimaryKey(name="seq", field=SimpleNamespace())

        assert doc.key().endswith(":3")


class TestKnnCopy:
    def test_sort_by_preserves_knn(self):
        class Doc(JsonModel, index=True):
            age: int = Field(index=True, sortable=True)
            emb: List[float] = Field(
                vector_options=VectorFieldOptions.flat(
                    type=VectorFieldOptions.TYPE.FLOAT32,
                    dimension=2,
                    distance_metric=VectorFieldOptions.DISTANCE_METRIC.COSINE,
                )
            )

        knn = m.KNNExpression(1, Doc.emb, b"\x00" * 8)
        sorted_query = Doc.find(knn=knn).sort_by("age")

        assert sorted_query.knn is knn
        assert "=>[KNN" in sorted_query.query
