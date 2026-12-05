# type: ignore
"""Unit tests for the protocol-aware RediSearch response parsers.

These tests cover the ``resp3_shim`` module which normalises both RESP2 and
RESP3 wire shapes produced by ``FT.SEARCH`` / ``FT.AGGREGATE`` /
``FT.AGGREGATE WITHCURSOR`` into a single legacy flat-pair representation
that the rest of pyredis-om can iterate uniformly.

The tests do not require a running Redis instance; they feed synthetic raw
responses to the parser functions and assert the normalised output.
"""

import pytest

from aredis_om.model.resp3_shim import (
    _decode_dict_keys,
    _info_attribute_to_resp3,
    extract_key_from_row,
    is_resp3_search_response,
    parse_ft_info_response,
    resp2_aggregate_to_resp3,
    resp2_info_to_resp3,
    resp2_search_to_resp3,
    split_cursor_response,
    split_search_response,
)

# ── is_resp3_search_response ────────────────────────────────────────────


class TestIsResp3SearchResponse:
    def test_returns_true_for_dict_with_results(self):
        raw = {"total_results": 1, "results": []}
        assert is_resp3_search_response(raw) is True

    def test_returns_false_for_flat_list(self):
        # RESP2 layout: [count, key, fields, ...]
        assert is_resp3_search_response([1, "k1", ["name", "Alice"]]) is False

    def test_returns_false_for_empty_dict(self):
        assert is_resp3_search_response({}) is False

    def test_returns_false_for_none(self):
        assert is_resp3_search_response(None) is False

    def test_returns_true_for_bytes_keys(self):
        # Regression: redis-py surfaces RESP3 map keys as bytes for raw
        # ``execute_command`` callers even when ``decode_responses=True``.
        raw = {
            b"attributes": [],
            b"format": b"STRING",
            b"results": [],
            b"total_results": 0,
            b"warning": [],
        }
        assert is_resp3_search_response(raw) is True

    def test_returns_true_for_bytes_results_key_only(self):
        raw = {b"results": []}
        assert is_resp3_search_response(raw) is True

    def test_returns_true_for_bytes_total_results_key_only(self):
        raw = {b"total_results": 0}
        assert is_resp3_search_response(raw) is True


# ── _decode_dict_keys ───────────────────────────────────────────────────


class TestDecodeDictKeys:
    def test_decodes_bytes_keys_to_str(self):
        raw = {b"results": [], b"total_results": 1}
        out = _decode_dict_keys(raw)
        assert set(out.keys()) == {"results", "total_results"}
        assert out["results"] == []
        assert out["total_results"] == 1

    def test_preserves_str_keys(self):
        raw = {"results": [], "total_results": 1}
        out = _decode_dict_keys(raw)
        assert out == raw

    def test_mixed_keys(self):
        raw = {"results": [], b"total_results": 1, b"extra": b"value"}
        out = _decode_dict_keys(raw)
        assert set(out.keys()) == {"results", "total_results", "extra"}
        # Values are left untouched.
        assert out["extra"] == b"value"

    def test_passes_through_non_dict(self):
        assert _decode_dict_keys([1, 2, 3]) == [1, 2, 3]
        assert _decode_dict_keys(None) is None
        assert _decode_dict_keys("abc") == "abc"

    def test_invalid_utf8_keys_do_not_raise(self):
        # ``errors="ignore"`` means non-UTF-8 bytes don't crash the decoder.
        raw = {b"\xff\xfe": "value"}
        out = _decode_dict_keys(raw)
        assert "value" in out.values()


# ── split_search_response — RESP2 ───────────────────────────────────────


class TestSplitSearchResponseResp2:
    def test_basic_three_rows(self):
        raw = [
            3,
            "doc:1",
            ["name", "Alice", "age", "30"],
            "doc:2",
            ["name", "Bob", "age", "25"],
            "doc:3",
            ["name", "Carol", "age", "40"],
        ]
        total, rows = split_search_response(raw, protocol=2, command="search")
        assert total == 3
        assert len(rows) == 3
        # Each row is a flat pair list with __key prepended.
        assert rows[0] == ["__key", "doc:1", "name", "Alice", "age", "30"]
        assert rows[1] == ["__key", "doc:2", "name", "Bob", "age", "25"]
        assert rows[2] == ["__key", "doc:3", "name", "Carol", "age", "40"]

    def test_empty_results(self):
        total, rows = split_search_response([0], protocol=2, command="search")
        assert total == 0
        assert rows == []

    def test_none_fields_skipped(self):
        # NOCONTENT rows have fields=None.
        raw = [2, "doc:1", None, "doc:2", ["name", "Alice"]]
        total, rows = split_search_response(raw, protocol=2, command="search")
        assert total == 2
        assert len(rows) == 1
        assert rows[0] == ["__key", "doc:2", "name", "Alice"]

    def test_aggregate_layout_uses_flat_pair_rows(self):
        # RESP2 FT.AGGREGATE returns ``[count, row1_pairs, row2_pairs, ...]``
        # (each row is already a flat-pair list, not a key + fields pair).
        raw = [
            2,
            ["__key", "doc:1", "count", "5"],
            ["__key", "doc:2", "count", "10"],
        ]
        total, rows = split_search_response(raw, protocol=2, command="aggregate")
        assert total == 2
        assert rows == [
            ["__key", "doc:1", "count", "5"],
            ["__key", "doc:2", "count", "10"],
        ]

    def test_protocol_sniffing_picks_resp2_for_list(self):
        raw = [1, "doc:1", ["name", "Alice"]]
        total, rows = split_search_response(raw, command="search")
        assert total == 1
        assert rows == [["__key", "doc:1", "name", "Alice"]]


# ── split_search_response — RESP3 ───────────────────────────────────────


class TestSplitSearchResponseResp3:
    def test_basic_three_rows(self):
        raw = {
            "total_results": 3,
            "format": "STRING",
            "attributes": [],
            "warning": [],
            "results": [
                {
                    "id": "doc:1",
                    "extra_attributes": {"name": "Alice", "age": "30"},
                    "values": [],
                },
                {
                    "id": "doc:2",
                    "extra_attributes": {"name": "Bob", "age": "25"},
                    "values": [],
                },
                {
                    "id": "doc:3",
                    "extra_attributes": {"name": "Carol", "age": "40"},
                    "values": [],
                },
            ],
        }
        total, rows = split_search_response(raw, protocol=3, command="search")
        assert total == 3
        assert len(rows) == 3
        # First row has id + extra_attributes flattened.
        assert rows[0] == ["id", "doc:1", "name", "Alice", "age", "30"]
        assert rows[1] == ["id", "doc:2", "name", "Bob", "age", "25"]
        assert rows[2] == ["id", "doc:3", "name", "Carol", "age", "40"]

    def test_score_values_appear_after_extra_attributes(self):
        raw = {
            "total_results": 1,
            "results": [
                {
                    "id": "doc:1",
                    "extra_attributes": {"name": "Alice"},
                    "values": [["__score", "0.95"]],
                }
            ],
        }
        total, rows = split_search_response(raw, protocol=3, command="search")
        assert total == 1
        assert rows[0] == ["id", "doc:1", "name", "Alice", "__score", "0.95"]

    def test_empty_results(self):
        total, rows = split_search_response(
            {"total_results": 0, "results": []}, protocol=3
        )
        assert total == 0
        assert rows == []

    def test_missing_total_results_defaults_to_zero(self):
        total, rows = split_search_response({"results": []}, protocol=3)
        assert total == 0
        assert rows == []

    def test_bytes_keys_are_decoded_values_preserved(self):
        # Field names are always decoded to ``str`` for use as dict keys;
        # values are left in their native form so the caller can decide
        # whether to decode them (this matches the historical pyredis-om
        # behaviour where ``convert_timestamp_to_datetime`` and friends
        # operate on the raw value).
        raw = {
            "total_results": 1,
            "results": [
                {
                    "id": b"doc:1",
                    "extra_attributes": {b"name": b"Alice"},
                    "values": [],
                }
            ],
        }
        total, rows = split_search_response(raw, protocol=3, command="search")
        assert total == 1
        assert rows[0] == ["id", b"doc:1", "name", b"Alice"]

    def test_top_level_bytes_keys_with_empty_results(self):
        # Regression for issue #N: redis-py can surface the entire RESP3
        # FT.SEARCH dict with bytes keys (b"results", b"total_results",
        # b"attributes", b"format", b"warning").  Without bytes-aware
        # detection this would fall through to the RESP2 path and raise
        # ``KeyError: 2``.
        raw = {
            b"attributes": [],
            b"format": b"STRING",
            b"results": [],
            b"total_results": 0,
            b"warning": [],
        }
        total, rows = split_search_response(raw, protocol=3, command="search")
        assert total == 0
        assert rows == []

    def test_top_level_bytes_keys_protocol_sniffing(self):
        # Even with ``protocol=None`` the bytes-keyed dict must be detected
        # as RESP3 (so callers that don't know the protocol still work).
        raw = {
            b"attributes": [],
            b"format": b"STRING",
            b"results": [],
            b"total_results": 0,
            b"warning": [],
        }
        total, rows = split_search_response(raw, command="search")
        assert total == 0
        assert rows == []

    def test_top_level_bytes_keys_with_data(self):
        raw = {
            b"attributes": [],
            b"format": b"STRING",
            b"results": [
                {
                    b"id": b"doc:1",
                    b"extra_attributes": {b"name": b"Alice", b"age": b"30"},
                    b"values": [],
                },
                {
                    b"id": b"doc:2",
                    b"extra_attributes": {b"name": b"Bob", b"age": b"25"},
                    b"values": [],
                },
            ],
            b"total_results": 2,
            b"warning": [],
        }
        total, rows = split_search_response(raw, protocol=3, command="search")
        assert total == 2
        assert rows[0] == ["id", b"doc:1", "name", b"Alice", "age", b"30"]
        assert rows[1] == ["id", b"doc:2", "name", b"Bob", "age", b"25"]

    def test_aggregate_layout_no_id_field(self):
        # FT.AGGREGATE rows don't have an ``id`` field; __key appears in
        # ``extra_attributes`` instead.
        raw = {
            "total_results": 2,
            "results": [
                {
                    "extra_attributes": {"__key": "doc:1", "count": "5"},
                    "values": [],
                },
                {
                    "extra_attributes": {"__key": "doc:2", "count": "10"},
                    "values": [],
                },
            ],
        }
        total, rows = split_search_response(raw, protocol=3, command="aggregate")
        assert total == 2
        assert rows[0] == ["__key", "doc:1", "count", "5"]
        assert rows[1] == ["__key", "doc:2", "count", "10"]


# ── split_cursor_response — RESP2 ───────────────────────────────────────


class TestSplitCursorResponseResp2:
    def test_wrapped_with_cursor_id(self):
        raw = [
            [
                2,
                ["__key", "doc:1"],
                ["__key", "doc:2"],
            ],
            12345,
        ]
        rows, cursor_id = split_cursor_response(raw, protocol=2)
        assert cursor_id == 12345
        assert rows == [["__key", "doc:1"], ["__key", "doc:2"]]

    def test_cursor_id_zero_when_no_more_pages(self):
        raw = [[1, ["__key", "doc:1"]], 0]
        rows, cursor_id = split_cursor_response(raw, protocol=2)
        assert cursor_id == 0
        assert rows == [["__key", "doc:1"]]


# ── split_cursor_response — RESP3 ───────────────────────────────────────


class TestSplitCursorResponseResp3:
    def test_dict_with_cursor_id(self):
        raw = [
            {
                "total_results": 2,
                "results": [
                    {"extra_attributes": {"__key": "doc:1"}, "values": []},
                    {"extra_attributes": {"__key": "doc:2"}, "values": []},
                ],
            },
            12345,
        ]
        rows, cursor_id = split_cursor_response(raw, protocol=3)
        assert cursor_id == 12345
        assert rows == [
            ["__key", "doc:1"],
            ["__key", "doc:2"],
        ]

    def test_dict_alone_means_no_more_pages(self):
        raw = {"total_results": 1, "results": []}
        rows, cursor_id = split_cursor_response(raw, protocol=3)
        assert cursor_id == 0
        assert rows == []

    @pytest.mark.parametrize("protocol", [None, 2, 3])
    def test_wire_shape_wins_over_protocol_hint(self, protocol):
        # RedisCluster reports protocol 2 while answering FT.AGGREGATE
        # WITHCURSOR with RESP3 maps; the hint must not drop the rows.
        raw = [
            {
                "total_results": 2,
                "results": [
                    {"extra_attributes": {"__key": "doc:1"}, "values": []},
                    {"extra_attributes": {"__key": "doc:2"}, "values": []},
                ],
            },
            12345,
        ]
        rows, cursor_id = split_cursor_response(raw, protocol=protocol)

        assert cursor_id == 12345
        assert rows == [["__key", "doc:1"], ["__key", "doc:2"]]

    def test_resp2_rows_still_parse_with_resp3_hint(self):
        raw = [[2, ["__key", "doc:1"], ["__key", "doc:2"]], 12345]
        rows, cursor_id = split_cursor_response(raw, protocol=3)

        assert cursor_id == 12345
        assert rows == [["__key", "doc:1"], ["__key", "doc:2"]]

    def test_empty_response(self):
        rows, cursor_id = split_cursor_response(None, protocol=3)
        assert rows == []
        assert cursor_id == 0

    def test_string_cursor_id_is_coerced(self):
        # redis-py may surface cursor IDs as strings on some Redis versions.
        raw = [{"total_results": 0, "results": []}, "0"]
        rows, cursor_id = split_cursor_response(raw, protocol=3)
        assert cursor_id == 0


# ── extract_key_from_row ────────────────────────────────────────────────


class TestExtractKeyFromRow:
    def test_string_key_in_flat_row(self):
        assert extract_key_from_row(["__key", "doc:1", "name", "Alice"]) == "doc:1"

    def test_bytes_key_in_flat_row(self):
        assert extract_key_from_row([b"__key", b"doc:1"]) == "doc:1"

    def test_missing_key_returns_none(self):
        assert extract_key_from_row(["name", "Alice"]) is None

    def test_empty_row_returns_none(self):
        assert extract_key_from_row([]) is None


# ── resp2_search_to_resp3 ───────────────────────────────────────────────


class TestResp2SearchToResp3:
    def test_converts_flat_reply(self):
        raw = [1, "doc:1", ["name", "Alice", "age", "30"]]
        assert resp2_search_to_resp3(raw) == {
            "total_results": 1,
            "results": [
                {"id": "doc:1", "extra_attributes": {"name": "Alice", "age": "30"}}
            ],
        }

    def test_decodes_bytes_keys_and_total(self):
        raw = [b"2", b"doc:1", [b"name", b"Alice"], b"doc:2", [b"name", b"Bob"]]
        converted = resp2_search_to_resp3(raw)
        assert converted["total_results"] == 2
        assert converted["results"][0]["extra_attributes"] == {"name": b"Alice"}

    def test_nocontent_entry_has_empty_extra_attributes(self):
        raw = [1, "doc:1", None]
        converted = resp2_search_to_resp3(raw)
        assert converted["results"] == [{"id": "doc:1", "extra_attributes": {}}]

    def test_empty_reply_returns_none(self):
        assert resp2_search_to_resp3([]) is None

    def test_non_list_returns_none(self):
        assert resp2_search_to_resp3({"total_results": 0}) is None

    def test_malformed_total_returns_none(self):
        assert resp2_search_to_resp3(["not-a-number", "doc:1", []]) is None


# ── resp2_aggregate_to_resp3 ────────────────────────────────────────────


class TestResp2AggregateToResp3:
    def test_converts_rows(self):
        raw = [2, ["__key", "doc:1", "cnt", "3"], ["__key", "doc:2", "cnt", "4"]]
        assert resp2_aggregate_to_resp3(raw) == {
            "total_results": 2,
            "results": [
                {"extra_attributes": {"__key": "doc:1", "cnt": "3"}},
                {"extra_attributes": {"__key": "doc:2", "cnt": "4"}},
            ],
        }

    def test_passes_through_dict_rows(self):
        row = {"extra_attributes": {"a": "1"}}
        assert resp2_aggregate_to_resp3([1, row])["results"] == [row]

    def test_empty_reply_returns_none(self):
        assert resp2_aggregate_to_resp3([]) is None

    def test_non_list_returns_none(self):
        assert resp2_aggregate_to_resp3(None) is None


# ── resp2_info_to_resp3 ─────────────────────────────────────────────────


class TestResp2InfoToResp3:
    def test_converts_top_level_pairs(self):
        raw = ["index_name", "idx", "num_docs", 2]
        assert resp2_info_to_resp3(raw) == {"index_name": "idx", "num_docs": 2}

    def test_non_list_returns_none(self):
        assert resp2_info_to_resp3({"index_name": "idx"}) is None

    def test_converts_flat_attribute_lists_into_maps(self):
        raw = [
            "index_name",
            "idx",
            "attributes",
            [
                [
                    "identifier",
                    "name",
                    "attribute",
                    "name",
                    "user_indexed_memory",
                    0,
                    "type",
                    "TEXT",
                    "WITH_SUFFIX_TRIE",
                    "0",
                    "NO_STEM",
                    "1",
                    "WEIGHT",
                    "1",
                    "SORTABLE",
                    "1",
                    "UNF",
                    "0",
                ]
            ],
        ]
        attrs = resp2_info_to_resp3(raw)["attributes"][0]
        assert attrs["identifier"] == "name"
        assert attrs["attribute"] == "name"
        assert attrs["type"] == "TEXT"
        assert attrs["WEIGHT"] == "1"
        assert attrs["flags"] == ["NOSTEM", "SORTABLE"]
        assert "user_indexed_memory" not in attrs
        assert list(attrs) == ["identifier", "attribute", "type", "WEIGHT", "flags"]

    def test_tag_attribute_keeps_separator_and_flags(self):
        raw = [
            "attributes",
            [
                [
                    "identifier",
                    "tags",
                    "attribute",
                    "tags",
                    "type",
                    "TAG",
                    "SEPARATOR",
                    "|",
                    "CASESENSITIVE",
                    "0",
                    "SORTABLE",
                    "0",
                ]
            ],
        ]
        attrs = resp2_info_to_resp3(raw)["attributes"][0]
        assert attrs["SEPARATOR"] == "|"
        assert attrs["flags"] == []

    def test_vector_attribute_flattens_nested_index_and_algorithm(self):
        raw = [
            "attributes",
            [
                [
                    "identifier",
                    "vec",
                    "attribute",
                    "vec",
                    "type",
                    "VECTOR",
                    "index",
                    [
                        "capacity",
                        10240,
                        "dimensions",
                        4,
                        "distance_metric",
                        "COSINE",
                        "size",
                        0,
                        "data_type",
                        "FLOAT32",
                    ],
                    "algorithm",
                    [
                        "name",
                        "HNSW",
                        "m",
                        16,
                        "ef_construction",
                        200,
                        "ef_runtime",
                        10,
                    ],
                ]
            ],
        ]
        attrs = resp2_info_to_resp3(raw)["attributes"][0]
        assert attrs["dim"] == 4
        assert attrs["distance_metric"] == "COSINE"
        assert attrs["data_type"] == "FLOAT32"
        assert attrs["algorithm"] == "HNSW"
        assert attrs["M"] == 16
        assert attrs["ef_construction"] == 200
        assert attrs["ef_runtime"] == 10
        assert "index" not in attrs


# ── parse_ft_info_response ──────────────────────────────────────────────


class TestParseFtInfoResponse:
    def test_nested_index_errors_flat_list_is_parsed(self):
        raw = [
            "hash_indexing_failures",
            2,
            "Index Errors",
            ["last indexing error", "bad value", "last indexing error key", "doc:1"],
        ]
        info = parse_ft_info_response(raw)
        assert info["Index Errors"] == {
            "last indexing error": "bad value",
            "last indexing error key": "doc:1",
        }

    def test_dict_reply_passes_through(self):
        raw = {"index_name": "idx", "Index Errors": {"a": "b"}}
        assert parse_ft_info_response(raw)["Index Errors"] == {"a": "b"}

    def test_non_mapping_returns_empty(self):
        assert parse_ft_info_response(None) == {}

    def test_malformed_total_returns_none(self):
        assert resp2_aggregate_to_resp3(["nope", ["a", "1"]]) is None

    def test_scalar_rows_are_skipped(self):
        converted = resp2_aggregate_to_resp3([1, "garbage", ["a", "1"]])
        assert converted["results"] == [{"extra_attributes": {"a": "1"}}]


class TestSplitSearchResponseEdgeCases:
    def test_non_dict_entries_in_resp3_results_are_skipped(self):
        raw = {
            "total_results": 2,
            "results": [None, {"id": "k", "extra_attributes": {"a": "1"}}],
        }
        total, rows = split_search_response(raw, protocol=3)
        assert total == 2
        assert rows == [["id", "k", "a", "1"]]

    def test_resp2_aggregate_accepts_dict_rows(self):
        total, rows = split_search_response(
            [2, {"extra_attributes": {"a": "1"}}, ["b", "2"]], command="aggregate"
        )
        assert total == 2
        assert rows == [["a", "1"], ["b", "2"]]

    def test_empty_or_missing_reply(self):
        assert split_search_response([]) == (0, [])
        assert split_search_response(None) == (0, [])

    def test_cursor_with_a_non_container_payload_keeps_the_cursor_id(self):
        assert split_cursor_response([None, 7]) == ([], 7)


class TestInfoAttributeShapes:
    def test_attribute_map_is_passed_through(self):
        attr = {"identifier": "a", "field_name": "a", "type": "TAG"}
        assert _info_attribute_to_resp3(attr) is attr

    def test_resp3_attributes_inside_a_flat_info_reply_are_kept(self):
        attr = {"identifier": "a", "field_name": "a", "type": "TAG"}
        info = resp2_info_to_resp3(["index_name", "idx", "attributes", [attr]])
        assert info["attributes"] == [attr]
