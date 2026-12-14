"""RedisVL integration for Redis OM.

This module is an *escape hatch* into `RedisVL <https://github.com/redis/redis-vl-python>`_:
it converts a Redis OM model into a RedisVL ``IndexSchema``
(:func:`to_redisvl_schema`) and hands out a ready-to-use
``AsyncSearchIndex``/``SearchIndex`` wired to the model's ``Meta.database``
(:func:`get_redisvl_index`). Advanced search (``FT.HYBRID``, aggregations,
vector policies, SVS-VAMANA) stays in RedisVL — OM does not reimplement it.

The generated schema is *faithful to the index OM's own ``Migrator``
creates*, so indexes built by either engine are interchangeable:

- ``full_text_search=True`` strings produce the same dual fields OM renders
  (``body`` TAG + ``body_fts`` TEXT, the latter aliased to the same JSON
  path / hash field), so ``HybridQuery(text_field_name="body_fts")`` works
  against an OM-migrated index and OM queries keep working on a
  RedisVL-created one.
- ``List[str]`` tag fields use the ``$.field[*]`` JSON path OM emits.
- Vector attrs (dims, distance metric, algorithm, datatype, and the
  FLAT/HNSW tuning knobs) map one-to-one from ``VectorFieldOptions``.

RedisVL is an **optional** dependency — install it with::

    pip install 'pyredis-om[redisvl]'

This module imports cleanly without it; the helpers raise a helpful
``ImportError`` only when called.

Example::

    from aredis_om import Field, JsonModel, VectorFieldOptions
    from aredis_om.redisvl import get_redisvl_index, to_redisvl_schema

    class Document(JsonModel, index=True):
        title: str = Field(index=True)
        body: str = Field(full_text_search=True)
        embedding: list[float] = Field(
            vector_options=VectorFieldOptions.flat(
                type=VectorFieldOptions.TYPE.FLOAT32,
                dimension=384,
                distance_metric=VectorFieldOptions.DISTANCE_METRIC.COSINE,
            )
        )

    # A RedisVL IndexSchema for advanced operations
    schema = to_redisvl_schema(Document)

    # Or a ready-to-use index wired to the model's connection
    index = get_redisvl_index(Document)
    results = await index.query(VectorQuery(
        vector=[0.1] * 384,
        vector_field_name="embedding",
        num_results=10,
    ))

    # Hybrid text+vector search (Redis 8.4+, redis-py 7.1+); routes
    # FT.HYBRID correctly when Meta.database is a Redis Cluster client.
    from redisvl.query import HybridQuery

    results = await hybrid_search(index, HybridQuery(
        text="running shoes",
        text_field_name="body_fts",
        vector=[0.1] * 384,
        vector_field_name="embedding",
        combination_method="LINEAR",
        linear_alpha=0.5,
    ))
"""

import datetime
import importlib
import logging
import re
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    List,
    Mapping,
    Optional,
    Sequence,
    Type,
    Union,
)

from redis.asyncio.cluster import RedisCluster as AsyncRedisCluster

from ._compat import FieldInfo as PydanticFieldInfo
from .model.model import (
    SINGLE_VALUE_TAG_FIELD_SEPARATOR,
    Coordinates,
    FieldInfo,
    JsonModel,
    RedisModel,
    VectorFieldOptions,
    get_outer_type,
    is_numeric_type,
    is_supported_container_type,
    should_index_field,
)

if TYPE_CHECKING:  # pragma: no cover
    from redisvl.index import AsyncSearchIndex, SearchIndex
    from redisvl.query import (
        AggregationQuery,
        BaseQuery,
        CountQuery,
        FilterQuery,
        HybridQuery,
        RangeQuery,
        TextQuery,
        VectorQuery,
        VectorRangeQuery,
    )
    from redisvl.query.filter import FilterExpression, Num, Tag, Text
    from redisvl.schema import IndexSchema


log = logging.getLogger(__name__)

_LAZY_IMPORT_MESSAGE = (
    "The RedisVL integration requires the 'redisvl' package. "
    "Install it with: pip install 'pyredis-om[redisvl]'"
)


def _import_redisvl():
    """Import redisvl lazily, raising a helpful error when it is missing."""
    try:
        import redisvl
    except ImportError as e:  # pragma: no cover - exercised without extra
        raise ImportError(_LAZY_IMPORT_MESSAGE) from e
    return redisvl


def _is_cluster_client(client: Any) -> bool:
    """True when ``client`` is an async Redis Cluster client."""
    return isinstance(client, AsyncRedisCluster)


def _get_field_type(
    field_name: str,
    field_type: Any,
    field_info: FieldInfo | PydanticFieldInfo,
    is_json: bool,
) -> List[Dict[str, Any]]:
    """Convert an OM field to RedisVL field definitions.

    Returns a *list* because one OM field can map to several RediSearch
    fields: ``full_text_search=True`` strings are indexed by OM as both a
    TAG (exact match, plain field name) and a TEXT (full-text, ``_fts``
    suffix) field over the same value, and the generated schema mirrors
    that so OM- and RedisVL-created indexes stay interchangeable.
    """
    if not should_index_field(field_info, class_index_default=True):
        return []

    vector_options: Optional[VectorFieldOptions] = getattr(
        field_info, "vector_options", None
    )
    sortable = getattr(field_info, "sortable", False) is True
    full_text_search = getattr(field_info, "full_text_search", False) is True
    case_sensitive = getattr(field_info, "case_sensitive", False) is True
    separator = getattr(field_info, "separator", SINGLE_VALUE_TAG_FIELD_SEPARATOR)

    # Vector field — attrs map one-to-one from VectorFieldOptions.
    if vector_options:
        attrs: Dict[str, Any] = {
            "dims": vector_options.dimension,
            "distance_metric": vector_options.distance_metric.name.lower(),
            # ``.value`` (not ``.name``) so SVS renders as "svs-vamana" —
            # redisvl's algorithm discriminator string. FLAT/HNSW are
            # unchanged (name == value for them).
            "algorithm": vector_options.algorithm.value.lower(),
            "datatype": vector_options.type.name.lower(),
        }
        if vector_options.initial_cap:
            attrs["initial_cap"] = vector_options.initial_cap
        if vector_options.algorithm.name == "FLAT":
            if vector_options.block_size:
                attrs["block_size"] = vector_options.block_size
        elif vector_options.algorithm.name == "HNSW":
            if vector_options.m:
                attrs["m"] = vector_options.m
            if vector_options.ef_construction:
                attrs["ef_construction"] = vector_options.ef_construction
            if vector_options.ef_runtime:
                attrs["ef_runtime"] = vector_options.ef_runtime
            if vector_options.epsilon:
                attrs["epsilon"] = vector_options.epsilon
        elif vector_options.algorithm.name == "SVS":
            # SVS-VAMANA attributes (Redis 8.2+). ``compression`` must match
            # one of redisvl's enum values exactly: LVQ4, LVQ4x4, LVQ4x8,
            # LVQ8 (all already uppercase) and LeanVec4x8 / LeanVec8x8
            # (mixed case — RedisVL's ``CompressionType`` ``Enum`` values).
            if vector_options.compression:
                attrs["compression"] = vector_options.compression
            if vector_options.construction_window_size:
                attrs["construction_window_size"] = (
                    vector_options.construction_window_size
                )
            if vector_options.graph_max_degree:
                attrs["graph_max_degree"] = vector_options.graph_max_degree
            if vector_options.search_window_size:
                attrs["search_window_size"] = vector_options.search_window_size
            if vector_options.training_threshold:
                attrs["training_threshold"] = vector_options.training_threshold
            if vector_options.reduce:
                attrs["reduce"] = vector_options.reduce
            if vector_options.epsilon:
                attrs["epsilon"] = vector_options.epsilon
        return [{"name": field_name, "type": "vector", "attrs": attrs}]

    # Boolean — OM indexes it as a bare TAG (RediSearch's default
    # separator applies, so no separator attr is needed for fidelity).
    # Must be checked before numeric: ``bool`` subclasses ``int``.
    if field_type is bool:
        return [{"name": field_name, "type": "tag", "attrs": {"sortable": sortable}}]

    # Numeric field (also datetime/date, which OM indexes as NUMERIC).
    if is_numeric_type(field_type) or field_type in (
        datetime.datetime,
        datetime.date,
    ):
        return [
            {"name": field_name, "type": "numeric", "attrs": {"sortable": sortable}}
        ]

    # Geo field (OM's Coordinates type).
    if field_type is Coordinates:
        return [{"name": field_name, "type": "geo", "attrs": {"sortable": sortable}}]

    # String field.
    if isinstance(field_type, type) and issubclass(field_type, str):
        if full_text_search:
            # Dual mapping matching OM's own FT.CREATE rendering:
            # ``body TAG SEPARATOR |`` + ``body AS body_fts TEXT`` (hash)
            # or ``$.body AS body TAG ...`` + ``$.body AS body_fts TEXT``
            # (json). The TEXT field is named ``{name}_fts`` and points at
            # the same underlying value.
            tag_field: Dict[str, Any] = {
                "name": field_name,
                "type": "tag",
                "attrs": {"separator": separator, "case_sensitive": case_sensitive},
            }
            text_field: Dict[str, Any] = {
                "name": f"{field_name}_fts",
                "type": "text",
                "attrs": {"sortable": sortable},
            }
            if is_json:
                text_field["path"] = f"$.{field_name}"
            # For hash storage, RedisVL's IndexSchema strips ``path`` (hash
            # fields don't take JSON paths), so ``to_redisvl_schema`` sets
            # the aliasing path on the field object after construction.
            else:
                text_field["path"] = field_name
            return [tag_field, text_field]
        return [
            {
                "name": field_name,
                "type": "tag",
                "attrs": {
                    "separator": separator,
                    "case_sensitive": case_sensitive,
                    "sortable": sortable,
                },
            }
        ]

    # List of strings -> TAG. OM indexes JSON arrays as ``$.field[*]``.
    if is_supported_container_type(field_type):
        from typing import get_args

        inner_types = get_args(field_type)
        if inner_types and inner_types[0] is str:
            tag_list_field: Dict[str, Any] = {
                "name": field_name,
                "type": "tag",
                "attrs": {"separator": separator, "sortable": sortable},
            }
            if is_json:
                tag_list_field["path"] = f"$.{field_name}[*]"
            return [tag_list_field]
        return []

    # Embedded models are expanded by OM into per-sub-field index entries
    # (``address_city`` etc.). Flattening them here would duplicate OM's
    # recursion, so they are skipped — the schema remains usable for
    # querying an OM-created index.
    if isinstance(field_type, type) and issubclass(field_type, RedisModel):
        log.debug(
            "Skipping embedded model field %r in RedisVL schema conversion; "
            "OM indexes its sub-fields individually.",
            field_name,
        )
        return []

    # Default to tag for unknown types (matches upstream behavior).
    return [{"name": field_name, "type": "tag"}]


def to_redisvl_schema(model_cls: Type[RedisModel]) -> "IndexSchema":
    """Convert a Redis OM model to a RedisVL ``IndexSchema``.

    The schema is faithful to the index OM's ``Migrator`` creates for the
    same model (same index name, key prefix, storage type, and field
    names — including the ``_fts`` TEXT aliases), so indexes built by
    either engine are interchangeable.

    Args:
        model_cls: A HashModel or JsonModel class declared with
            ``index=True``.

    Returns:
        A RedisVL ``IndexSchema`` usable with ``SearchIndex`` /
        ``AsyncSearchIndex``.

    Raises:
        ValueError: If the model is not indexed.
        ImportError: If the optional ``redisvl`` package is not installed.

    Example::

        schema = to_redisvl_schema(MyModel)
        index = AsyncSearchIndex(schema=schema, redis_client=redis)
        results = await index.query(VectorQuery(...))
    """
    _import_redisvl()
    from redisvl.schema import IndexSchema

    # Indexed check: class-level ``index=True`` is stored by the metaclass
    # on ``_meta.index_enabled``; ``model_config['index']`` is the
    # Pydantic-level copy.
    model_config = getattr(model_cls, "model_config", {}) or {}
    is_indexed = bool(
        (isinstance(model_config, dict) and model_config.get("index") is True)
        or getattr(getattr(model_cls, "_meta", None), "index_enabled", False)
    )
    if not is_indexed:
        raise ValueError(
            f"Model {model_cls.__name__} is not indexed. "
            "Use 'class MyModel(JsonModel, index=True):' to enable indexing."
        )

    is_json = issubclass(model_cls, JsonModel)
    storage_type = "json" if is_json else "hash"

    index_name = model_cls.Meta.index_name
    key_prefix = model_cls.make_key("")

    fields: List[Dict[str, Any]] = []
    for name, field in model_cls.model_fields.items():
        field_type = get_outer_type(field)
        if field_type is None:
            # Unreachable for annotations pydantic accepts (``typing.Any`` is a class
            # instance on 3.11+, bare Union forms are rejected at class-creation).
            # Kept as a guard.
            continue  # pragma: no cover

        # Get FieldInfo (Pydantic may wrap in ``Annotated`` metadata).
        # Fork's OM attributes (``vector_options`` etc.) are properties on base FieldInfo,
        # so plain instances (e.g. metaclass-created ``pk``) work too.
        # Pydantic v2 stores FieldInfo in ``model_fields``; metadata branches are defensive.
        if (
            not isinstance(field, PydanticFieldInfo)
            and hasattr(field, "metadata")
            and len(field.metadata) > 0
            and isinstance(field.metadata[0], PydanticFieldInfo)
        ):
            field_info = field.metadata[0]  # pragma: no cover
        elif isinstance(field, PydanticFieldInfo):
            field_info = field
        else:
            continue  # pragma: no cover

        fields.extend(_get_field_type(name, field_type, field_info, is_json))

    schema = IndexSchema.from_dict(
        {
            "index": {
                "name": index_name,
                "prefix": key_prefix,
                "storage_type": storage_type,
            },
            "fields": fields,
        }
    )

    if not is_json:
        # Hash storage: IndexSchema forces ``path=None`` on construction,
        # but RedisVL's field rendering uses ``path`` as the raw field
        # reference with ``name`` as the alias. Setting it afterwards makes
        # the ``_fts`` TEXT field render as ``body AS body_fts TEXT`` —
        # exactly what OM's Migrator emits for hash models.
        for field_name, field_def in schema.fields.items():
            if field_name.endswith("_fts") and field_def.type == "text":
                field_def.path = field_name[: -len("_fts")]

    return schema


def get_redisvl_index(
    model_cls: Type[RedisModel],
    async_client: bool = True,
) -> "AsyncSearchIndex":
    """Get a RedisVL ``SearchIndex`` for a Redis OM model.

    The index is wired to the model's ``Meta.database`` connection — no
    user-managed connections needed. Index lifecycle stays with the
    caller: use ``await index.create()`` (or OM's ``Migrator``) before
    querying.

    Args:
        model_cls: A HashModel or JsonModel class declared with
            ``index=True``.
        async_client: If True (default), return an ``AsyncSearchIndex``.
            If False, return a sync ``SearchIndex``.

    Returns:
        A RedisVL search index connected to Redis.

    Raises:
        ValueError: If the model is not indexed.
        ImportError: If the optional ``redisvl`` package is not installed.

    Example::

        index = get_redisvl_index(MyModel)
        results = await index.query(VectorQuery(
            vector=query_embedding,
            vector_field_name="embedding",
            num_results=10,
        ))
    """
    schema = to_redisvl_schema(model_cls)
    redis_client = model_cls.db()

    # redisvl's reply post-processing cannot parse the native RESP3 reply
    # shapes (``'dict' object has no attribute 'docs'``), which only an
    # explicit ``protocol=3`` connection with legacy responses produces.
    # Default connections — including redis-py >= 8 defaults that speak
    # RESP3 on the wire — are passed through untouched.
    from aredis_om.ai._connection import (
        _redisvl_compatible_client,
        _standalone_sync_twin,
        _strip_async_incompatible_pool_kwargs,
        is_async_client,
    )
    from aredis_om.model.search_shim import ensure_redisvl_shims, shape_aware_client

    ensure_redisvl_shims()

    if async_client:
        from redisvl.index import AsyncSearchIndex

        return AsyncSearchIndex(
            schema=schema,
            redis_client=shape_aware_client(_redisvl_compatible_client(redis_client)),
        )
    else:
        from redisvl.index import SearchIndex

        if is_async_client(redis_client):
            # redisvl 0.28+ validates the client flavour and rejects async
            # clients on a sync ``SearchIndex``. Derive the sync twin from
            # the same connection kwargs (this also applies the RESP3
            # reply-shape adaptation, via the twin builder).
            redis_client = _standalone_sync_twin(redis_client)
        else:
            redis_client = _redisvl_compatible_client(redis_client)
        _strip_async_incompatible_pool_kwargs(redis_client)
        return SearchIndex(schema=schema, redis_client=shape_aware_client(redis_client))


async def hybrid_search(
    index: "AsyncSearchIndex",
    query: "HybridQuery",
    timeout: Optional[int] = None,
) -> List[Dict[str, Any]]:
    """Execute a RedisVL ``HybridQuery``, with Redis Cluster support.

    ``FT.HYBRID`` (Redis 8.4+, redis-py 7.1+) targets a single index, and
    an index name hashes to a single cluster slot — so on a cluster client
    the command must be pinned to one node. RedisVL ships cluster helpers
    for ``FT.SEARCH``/``FT.CREATE`` but none for ``FT.HYBRID``; this
    function fills the gap by mirroring RedisVL's own
    ``async_cluster_search`` routing (``target_nodes=[default_node]``).

    On non-cluster clients this simply delegates to ``index.query()``.

    Args:
        index: A RedisVL ``AsyncSearchIndex`` (e.g. from
            :func:`get_redisvl_index`).
        query: A RedisVL ``HybridQuery``.
        timeout: Optional server-side timeout in milliseconds. Applied on
            cluster clients only (appended as the ``FT.HYBRID`` ``TIMEOUT``
            argument); the non-cluster path delegates to redisvl's
            ``index.query()``, which takes no timeout parameter.

    Returns:
        The hybrid search results as a list of dicts, ordered by combined
        score — the same shape ``index.query(HybridQuery(...))`` returns.
    """
    client = getattr(index, "_redis_client", None) or await index._get_client()

    if not _is_cluster_client(client):
        # Default connections are passed straight through: redis-py >= 8
        # defaults speak RESP3 on the wire while preserving the legacy
        # response shapes redisvl parses. Only an *explicit* ``protocol=3``
        # connection with legacy responses opts into the native RESP3
        # shapes redisvl cannot parse (``'dict' object has no attribute
        # 'docs'``) — for those, query through a lightweight index over an
        # adapted (default-protocol) client.
        from aredis_om.ai._connection import (
            _redisvl_compatible_client,
            _redisvl_native_resp3_shapes,
        )

        if _redisvl_native_resp3_shapes(client):
            adapted = type(index)(
                schema=index.schema,
                redis_client=_redisvl_compatible_client(client),
            )
            # redisvl's ``query()`` takes no timeout parameter, so the
            # timeout can only be honored on the cluster path below, where
            # we build the FT.HYBRID command ourselves.
            return await adapted.query(query)
        return await index.query(query)

    # Cluster path: build the FT.HYBRID command exactly the way redis-py's
    # ``hybrid_search`` does, then pin it to the default node (an index
    # name hashes to a single slot, so fan-out is neither possible nor
    # correct — this mirrors redisvl's async_cluster_search).
    #
    # ``_convert_and_drop_empty_rows`` is a *private* redisvl symbol (0.27.x)
    # and ``get_protocol_version`` is undocumented — both can drift across
    # minor releases. Load them through the compat shim below so a rename
    # raises a clear, actionable error instead of an ImportError deep in
    # this function.
    from redis.client import NEVER_DECODE

    try:
        from redisvl.index.index import _convert_and_drop_empty_rows
        from redisvl.utils.redis_protocol import get_protocol_version
    except ImportError as e:
        raise ImportError(
            "redis-om's hybrid_search() relies on redisvl internals that "
            "changed in this redisvl version (expected in 0.27.x: "
            "redisvl.index.index._convert_and_drop_empty_rows, "
            "redisvl.utils.redis_protocol.get_protocol_version). Pin "
            "redisvl to a compatible version or open an issue at "
            "https://github.com/redis/redis-om-python."
        ) from e

    HYBRID_CMD = "FT.HYBRID"
    index_name = index.schema.index.name
    index._validate_hybrid_query(query)

    ft = client.ft(index_name)
    pieces: List[Any] = [HYBRID_CMD, index_name]
    pieces.extend(query.query.get_args())
    if query.combination_method is not None:
        pieces.extend(query.combination_method.get_args())
    post_processing = query.postprocessing_config
    if post_processing is not None and post_processing.build_args():
        pieces.extend(post_processing.build_args())
    if query.params:
        pieces.extend(ft.get_params_args(query.params))
    if timeout:
        pieces.extend(("TIMEOUT", timeout))

    options: Dict[str, Any] = {}
    if get_protocol_version(client) not in ["3", 3]:
        options[NEVER_DECODE] = True
    # redis-py >= 8.1 only parses FT.HYBRID when the query object is handed
    # to ``_parse_results``: without it, ``_parse_results`` short-circuits and
    # returns the raw reply (a RESP3 map), so ``results.results`` raises
    # ``AttributeError: 'dict' object has no attribute 'results'``. The query
    # object also carries the field-decoding metadata that the unified parser
    # reads, so pass it the way redis-py's own ``hybrid_search`` does.
    options["query"] = query.query
    if post_processing is not None:
        options["post_processing"] = post_processing

    node = client.get_default_node()
    res = await client.execute_command(*pieces, target_nodes=[node], **options)
    results = ft._parse_results(HYBRID_CMD, res, **options)
    return _convert_and_drop_empty_rows(results.results, "hybrid")


_MULTIVECTOR_IMPORT_MESSAGE = (
    "redis-om's redisvl_multi_vector_search() requires redisvl's "
    "MultiVectorQuery (redisvl >= 0.27.2). Upgrade redisvl or open an "
    "issue at https://github.com/redis/redis-om-python."
)

_SQL_IMPORT_MESSAGE = (
    "redis-om's redisvl_sql_query() requires redisvl's SQL support "
    "(the 'sql-redis' package). Install it with: "
    "pip install 'pyredis-om[redisvl-sql]'"
)

# SQL table names cannot contain ':' or '.', unlike OM's default index names.
_SQL_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# sql-redis' "load_all" schema strategy runs one concurrent FT.INFO per
# server index; size the SQL pool so that burst fits (redis-py default is 100).
_SQL_POOL_HEADROOM = 10
_SQL_DEFAULT_POOL_SIZE = 100


def _coerce_multi_vectors(vectors: Any) -> Any:
    """Normalise the accepted ``vectors`` forms for ``MultiVectorQuery``.

    Accepts a redisvl ``Vector``, a sequence of ``Vector`` objects, or a
    ``{field_name: embedding}`` mapping (the ergonomic form: one entry per
    vector field). Returns the value redisvl expects.
    """
    from redisvl.query.aggregate import Vector

    if isinstance(vectors, Vector):
        return vectors
    if isinstance(vectors, Mapping):
        if not vectors:
            raise ValueError(
                "redisvl_multi_vector_search: 'vectors' mapping is empty; "
                "pass at least one {field_name: embedding} entry."
            )
        return [
            Vector(vector=list(vector), field_name=str(field_name))
            for field_name, vector in vectors.items()
        ]
    if isinstance(vectors, (list, tuple)):
        if not vectors:
            raise ValueError(
                "redisvl_multi_vector_search: 'vectors' is empty; pass at "
                "least one Vector or {field_name: embedding} entry."
            )
        return list(vectors)
    raise TypeError(
        "redisvl_multi_vector_search: 'vectors' must be a redisvl Vector, a "
        "sequence of Vectors, or a {field_name: embedding} mapping; got "
        f"{type(vectors).__name__}."
    )


async def redisvl_multi_vector_search(
    model_cls: Type[RedisModel],
    vectors: Any,
    *,
    return_fields: Optional[Sequence[str]] = None,
    filter_expression: Optional[Any] = None,
    num_results: int = 10,
    dialect: int = 2,
    index: Optional[Any] = None,
) -> List[Dict[str, Any]]:
    """Run a RedisVL ``MultiVectorQuery`` against an OM model's index.

    Thin construct-and-execute wrapper (multi-vector search has no OM
    analogue); results are returned exactly as ``index.query()`` yields
    them, including per-vector ``distance_N`` / ``score_N`` fields and
    ``combined_score``.

    Args:
        model_cls: OM model class whose index to query.
        vectors: A ``{field_name: embedding}`` mapping, a single redisvl
            ``Vector``, or a sequence of ``Vector`` objects.
        return_fields: Optional field names to return.
        filter_expression: Optional redisvl filter expression (or raw
            query string) restricting the candidate documents.
        num_results: Maximum number of results (redisvl's ``num_results``).
        dialect: RediSearch query dialect (default ``2``).
        index: Optional pre-built index (e.g. from
            :func:`get_redisvl_index`). When omitted, one is built for
            ``model_cls``.

    Returns:
        The redisvl result rows, ordered by ``combined_score``.

    Raises:
        ImportError: If redisvl is missing or lacks ``MultiVectorQuery``.
        ValueError: If ``vectors`` is empty.
        TypeError: If ``vectors`` is not an accepted form.

    Example::

        from aredis_om.redisvl import redisvl_multi_vector_search

        rows = await redisvl_multi_vector_search(
            Doc,
            {"title_embedding": title_vec, "body_embedding": body_vec},
            return_fields=["title", "url"],
            num_results=5,
        )
    """
    _import_redisvl()
    try:
        from redisvl.query import MultiVectorQuery
    except ImportError as e:  # pragma: no cover - guarded for future drift
        raise ImportError(_MULTIVECTOR_IMPORT_MESSAGE) from e
    try:
        coerced = _coerce_multi_vectors(vectors)
    except ImportError as e:  # pragma: no cover - Vector moved/renamed
        raise ImportError(_MULTIVECTOR_IMPORT_MESSAGE) from e

    query = MultiVectorQuery(
        vectors=coerced,
        return_fields=list(return_fields) if return_fields is not None else None,
        filter_expression=filter_expression,
        num_results=num_results,
        dialect=dialect,
    )
    target = index if index is not None else get_redisvl_index(model_cls)
    return await target.query(query)


async def _server_index_count(client: Any) -> Optional[int]:
    """Number of RediSearch indexes on the server, or ``None`` if unknown."""
    from aredis_om.ai._connection import is_async_client

    try:
        if is_async_client(client):
            indexes = await client.execute_command("FT._LIST")
        else:
            indexes = client.execute_command("FT._LIST")
    except Exception:
        return None
    try:
        return len(indexes)
    except TypeError:  # pragma: no cover - unexpected reply shape
        return None


async def _sql_client_pool_size(
    client: Any, sql_redis_options: Optional[Dict[str, Any]]
) -> Optional[int]:
    """Pool size for *sql_redis_options*; ``None`` keeps redis-py's default."""
    if not sql_redis_options:
        return None
    if sql_redis_options.get("schema_cache_strategy") != "load_all":
        return None
    count = await _server_index_count(client)
    if count is None:
        return None
    return max(_SQL_DEFAULT_POOL_SIZE, count + _SQL_POOL_HEADROOM)


async def redisvl_sql_query(
    model_cls: Type[RedisModel],
    sql: str,
    *,
    params: Optional[Dict[str, Any]] = None,
    sql_redis_options: Optional[Dict[str, Any]] = None,
    index: Optional[Any] = None,
) -> List[Dict[str, Any]]:
    """Run a RedisVL ``SQLQuery`` (SQL against a model's index).

    Requires the ``sql-redis`` package (extra: ``pyredis-om[redisvl-sql]``,
    tested with ``sql-redis>=0.7.0,<1.0.0``). The SQL table name is the
    model's ``Meta.index_name``; SQL identifiers cannot contain colons,
    so set an explicit SQL-safe name::

        class Product(JsonModel, index=True):
            ...
            class Meta:
                index_name = "products"

    Queries run through a connection clone pinned to ``protocol=2``
    (sql-redis parses raw RESP2 reply lists); host, port, credentials and
    ``decode_responses`` are preserved.

    Args:
        model_cls: OM model class whose index to query.
        sql: The ``SELECT`` statement (table = model's ``Meta.index_name``).
        params: Optional ``{name: value}`` bindings for ``:name``
            placeholders (vectors, strings, numbers).
        sql_redis_options: Optional passthrough options for ``sql-redis``
            (e.g. ``{"schema_cache_strategy": "load_all"}``). ``load_all``
            loads every server index concurrently, so the clone's
            connection pool is pre-sized to the server's index count.
        index: Optional pre-built index. When omitted, one is built for
            ``model_cls`` over the RESP2 clone described above.

    Returns:
        The result rows as dicts.

    Raises:
        ImportError: If redisvl or its ``sql-redis`` extra is missing.
        RedisModelError: If the model is backed by a Redis Cluster client
            (``sql-redis`` has no cluster routing).

    Example::

        from aredis_om.redisvl import redisvl_sql_query

        rows = await redisvl_sql_query(
            Product,
            "SELECT title, price FROM products WHERE price < :max",
            params={"max": 100},
        )
    """
    _import_redisvl()
    try:
        from redisvl.query import SQLQuery
    except ImportError as e:  # pragma: no cover - guarded for future drift
        raise ImportError(_SQL_IMPORT_MESSAGE) from e

    query = SQLQuery(sql, params=params, sql_redis_options=sql_redis_options)

    from aredis_om.ai._connection import (
        is_async_client,
        resp2_client_for_model,
    )

    if index is not None:
        client = getattr(index, "_redis_client", None)
        if client is None:
            target = index
        else:
            pool_size = await _sql_client_pool_size(client, sql_redis_options)
            adapted = resp2_client_for_model(
                client=client,
                caller="redisvl_sql_query",
                max_connections=pool_size,
            )
            target = (
                index
                if adapted is client
                else type(index)(schema=index.schema, redis_client=adapted)
            )
    else:
        index_name = getattr(model_cls.Meta, "index_name", None)
        if index_name and not _SQL_IDENTIFIER_RE.match(index_name):
            from aredis_om.model.model import RedisModelError

            raise RedisModelError(
                "redisvl_sql_query: the model's index name "
                f"{index_name!r} is not a SQL identifier (SQL tables cannot "
                "contain ':' or '.'). Set an explicit SQL-safe name on "
                "Meta, e.g. class Meta: index_name = 'products'."
            )

        schema = to_redisvl_schema(model_cls)
        source_client = model_cls.db()
        pool_size = await _sql_client_pool_size(source_client, sql_redis_options)
        client = resp2_client_for_model(
            model_cls,
            caller="redisvl_sql_query",
            max_connections=pool_size,
        )
        if is_async_client(client):
            from redisvl.index import AsyncSearchIndex as index_cls
        else:
            from redisvl.index import SearchIndex as index_cls
        target = index_cls(schema=schema, redis_client=client)

    try:
        return await target.query(query)
    except ImportError as e:
        raise ImportError(_SQL_IMPORT_MESSAGE) from e


def _validate_json_schema_overrides(binding_id: str, overrides: Dict[str, Any]) -> None:
    """Validate JSON ``schema_overrides`` paths before the MCP server does.

    The MCP server inspects a JSON index with the field *alias* as ``name``
    and ``$.<alias>`` as the field path, and rejects overrides that change
    the discovered path. Validating here turns a server-start failure into
    a clear, early error.
    """
    for field in overrides.get("fields", []) or []:
        if not isinstance(field, dict):
            continue
        path = field.get("path")
        name = field.get("name")
        if path is not None and path != f"$.{name}":
            raise ValueError(
                f"{binding_id}: JSON schema_overrides paths must be "
                f"'$.<field>' (got {path!r} for field {name!r})."
            )


def to_redisvl_mcp_config(
    model_classes: List[Type[RedisModel]],
    redis_url: Optional[str] = None,
    *,
    read_only: bool = True,
    search_type: str = "vector",
    descriptions: Optional[Dict[str, str]] = None,
    vectorizers: Optional[Dict[str, Dict[str, Any]]] = None,
    runtime_overrides: Optional[Dict[str, Dict[str, Any]]] = None,
    schema_overrides: Optional[Dict[str, Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """Generate a redisvl MCP server config (YAML-ready dict) for OM models (U7).

    The returned dict matches redisvl's MCPConfig schema — dump it to
    YAML and run rvl mcp --config om_models.yaml (requires
    redisvl[mcp]). OM never owns the server lifecycle (decision D5 in
    PLAN.md); this is pure serialization and imports nothing from
    redisvl.mcp.

    The MCP server reconstructs schemas from *live index metadata*, so each
    model's index must already exist (e.g. via Migrator().run()). For
    vector/hybrid search, vectorizer entries name the vectorizer class
    redisvl should embed queries with; vector attribute reconstruction may
    need schema_overrides (passed through verbatim to the binding).

    Args:
        model_classes: One or more OM model classes (index=True).
        redis_url: Redis connection URL for the MCP server. Defaults to the
            REDIS_OM_URL environment variable.
        read_only: Disable the upsert-records built-in tool (default).
        search_type: "vector", "fulltext", or "hybrid".
        descriptions: Optional per-model binding descriptions
            ({model.__name__: text}).
        vectorizers: Optional per-model vectorizer config
            ({model.__name__: {"class": "OpenAITextVectorizer",
            "model": "text-embedding-3-small", ...extra kwargs}}).
            Required for "vector"/"hybrid" search unless the model
            declares auto-embedding (then derived automatically).
        runtime_overrides: Optional per-model runtime config overrides
            (merged over the generated defaults).
        schema_overrides: Optional per-model schema_overrides passed
            through to the binding verbatim.

    Returns:
        The MCP server configuration as a nested dict (JSON/YAML-serializable).

    Example::

        config = to_redisvl_mcp_config([Doc], read_only=True)
        import yaml, pathlib
        pathlib.Path("mcp.yaml").write_text(yaml.safe_dump(config))
        # then: rvl mcp --config mcp.yaml
    """
    import os

    if redis_url is None:
        redis_url = os.environ.get("REDIS_OM_URL", "redis://localhost:6379")

    descriptions = descriptions or {}
    vectorizers = vectorizers or {}
    runtime_overrides = runtime_overrides or {}
    schema_overrides = schema_overrides or {}

    builtin_tools: Dict[str, str] = {}
    if read_only:
        builtin_tools["upsert-records"] = "disabled"

    indexes: Dict[str, Any] = {}
    for model_cls in model_classes:
        is_json = issubclass(model_cls, JsonModel)
        binding_id = model_cls.__name__

        runtime: Dict[str, Any] = {}
        vectorizer_cfg: Optional[Dict[str, Any]] = None

        # Vector field discovery: first field with vector_options, favoring
        # auto-embedding fields (they carry a known vectorizer).
        specs = getattr(getattr(model_cls, "_meta", None), "embedding_fields", None)
        vector_field_name = None
        if specs:
            vector_field_name = next(iter(specs))
            if binding_id not in vectorizers:
                spec = specs[vector_field_name]
                ref = spec.vectorizer_ref
                if isinstance(ref, str) and ":" in ref:
                    provider, _, model_name = ref.partition(":")
                    class_name = {
                        "openai": "OpenAITextVectorizer",
                        "azure_openai": "AzureOpenAITextVectorizer",
                        "cohere": "CohereTextVectorizer",
                        "vertexai": "VertexAITextVectorizer",
                        "bedrock": "BedrockTextVectorizer",
                        "mistral": "MistralAITextVectorizer",
                        "gemini": "GoogleGenAIVectorizer",
                        "hf": "HFTextVectorizer",
                    }.get(provider)
                    if class_name is not None:
                        vectorizer_cfg = {"class": class_name, "model": model_name}
        else:
            for fname, field in model_cls.model_fields.items():
                if getattr(field, "vector_options", None) is not None:
                    vector_field_name = fname
                    break

        text_field_name = None
        for fname, field in model_cls.model_fields.items():
            if getattr(field, "full_text_search", False) is True:
                text_field_name = f"{fname}_fts"
                break

        if search_type in ("vector", "hybrid"):
            if vector_field_name is None:
                raise ValueError(
                    f"{binding_id} has no vector field; search_type="
                    f"{search_type!r} requires one."
                )
            runtime["vector_field_name"] = vector_field_name
            if vectorizer_cfg is None:
                vectorizer_cfg = vectorizers.get(binding_id)
            if vectorizer_cfg is None:
                raise ValueError(
                    f"{binding_id}: search_type={search_type!r} requires a "
                    "vectorizer. Pass vectorizers="
                    f'{{"{binding_id}": {{"class": "OpenAITextVectorizer", '
                    '"model": "text-embedding-3-small"}}} or declare '
                    "Field(vectorizer=...) on the vector field."
                )
        if search_type in ("fulltext", "hybrid"):
            if text_field_name is None:
                raise ValueError(
                    f"{binding_id} has no full_text_search field; "
                    f"search_type={search_type!r} requires one."
                )
            runtime["text_field_name"] = text_field_name

        runtime.update(runtime_overrides.get(binding_id, {}))

        binding: Dict[str, Any] = {
            "redis_name": model_cls.Meta.index_name,
            "search": {"type": search_type},
            "runtime": runtime,
        }
        if binding_id in descriptions:
            binding["description"] = descriptions[binding_id]
        binding["read_only"] = read_only
        if vectorizer_cfg is not None:
            binding["vectorizer"] = vectorizer_cfg
        if binding_id in schema_overrides:
            if is_json:
                _validate_json_schema_overrides(
                    binding_id, schema_overrides[binding_id]
                )
            binding["schema_overrides"] = schema_overrides[binding_id]
        indexes[binding_id] = binding

    return {
        "server": {
            "redis_url": redis_url,
            "builtin_tools": builtin_tools,
        },
        "indexes": indexes,
    }


# ── PEP 562 lazy re-exports ───────────────────────────────────────────────
#
# The RedisVL surface (index classes, queries, filters, schema) is exposed
# through this module's namespace without making redisvl a hard dependency:
# ``__getattr__`` only fires when a name is actually pulled, so the module
# still imports cleanly without the extra.
#
# ``__all__`` only promises names that exist across the whole tested floor
# (redisvl 0.27.2+). Names redisvl only ships in newer versions (e.g.
# ``HybridQuery`` companion classes, ``SQLQuery``, ``MultiVectorQuery``)
# still resolve opportunistically through ``__getattr__`` when the installed
# redisvl has them, but are deliberately not promised here.

_REDISVL_FORWARD_MODULES = (
    "redisvl.index",  # index classes
    "redisvl.query",  # VectorQuery, FilterQuery, HybridQuery, ...
    "redisvl.query.aggregate",  # AggregationQuery, AggregateHybridQuery, ...
    "redisvl.query.filter",  # Tag, Num, Text, FilterExpression, ...
    "redisvl.schema",  # IndexSchema, field factories
)

__all__ = [
    # OM helpers
    "get_redisvl_index",
    "to_redisvl_schema",
    "hybrid_search",
    "redisvl_multi_vector_search",
    "redisvl_sql_query",
    "to_redisvl_mcp_config",
    # Stable re-exports — present across the whole tested floor (0.27.2+)
    "AsyncSearchIndex",
    "SearchIndex",
    "IndexSchema",
    "AggregationQuery",
    "BaseQuery",
    "CountQuery",
    "FilterQuery",
    "RangeQuery",
    "TextQuery",
    "VectorQuery",
    "VectorRangeQuery",
    "FilterExpression",
    "Tag",
    "Num",
    "Text",
]


def __getattr__(name: str) -> Any:
    """Forward unknown names to redisvl modules, importing them lazily."""
    if name.startswith("_"):
        raise AttributeError(name)
    try:
        for module_name in _REDISVL_FORWARD_MODULES:
            module = importlib.import_module(module_name)
            if hasattr(module, name):
                return getattr(module, name)
    except ImportError as exc:
        raise ImportError(_LAZY_IMPORT_MESSAGE) from exc
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
