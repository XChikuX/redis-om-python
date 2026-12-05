# Redis OM Python — Agent Guide

Object mapping library for Redis built on Pydantic v2, utilizing Redis Search and Redis JSON.

* **Published Package:** `pyredis-om`
* **Async API (Source):** `aredis_om`
* **Sync API (Generated):** `redis_om`

## 1. Project Overview & Conventions

### External Research

* **Docs:** Use Context7 if available.
* **Web Search:** Limit to one `brave-web-search` call at a time to avoid rate limits (fallback to standard fetch).
* **Semble (code search): the repo lives in WSL2 — pass `repo` as `\\wsl.localhost\Ubuntu-24.04\root\code\redis-om-python`. Relative and `/root/...` paths resolve against the Windows drive and fail.**

#### When editing files:

"Before calling `edit_file`, call `read_file`. Copy `old_text` verbatim from the output **after the tab character on each line** — never the line numbers. Match indentation exactly. For multi-line `old_text`, join lines with `\n` in the JSON string. If `old_text` appears more than once in the file, include enough surrounding context to make it unique."

### Repository Facts

* **Version / Python:** `pyproject.toml` is authoritative. Python `>=3.11,<4.0` (CI tests 3.11–3.15).
* **Source of Truth:** All manual edits belong in `aredis_om/` or `tests/`.
* **Generated Artifacts:** `redis_om/` and `tests_sync/` (generated via `make sync`; git-ignored).
* **Tooling:** `uv` manages dependencies/workflows. `uv.lock` is committed (commit `4dcd256`) to enable CI caching; treat it as the source of truth for reproducible installs and bump it via `uv lock` when `pyproject.toml` changes.
* **Test Dependencies:** `pytest`, `pytest-asyncio`, `pytest-xdist`, `pytest-cov`, `pytest-codspeed`, `mypy`, `ruff`, `unasync`, `ipdb`, `coverage`, `email-validator`, `tox`, `strawberry-graphql`, `twine` (via `uv sync --extra dev`).
* **Redis Targets:** * Local: `redis:alpine` (Redis 8.12, 6380), `valkey/valkey-bundle:alpine` (6381, floating tag in `docker-compose.yml` — currently resolves to valkey 9.2.0 / valkey-search 1.3.0, the same image as the explicit `9.2.0-alpine` tag; upstream publishes no 9.2.1 bundle tag, and `valkey/valkey:9.2.1-alpine` is core-only, without search/json).
* CI: `redis:8-alpine` (6379).


* **RESP3 Shim:** `aredis_om/model/resp3_shim.py` normalizes RESP3 dicts from `FT.SEARCH`, `FT.AGGREGATE`, and `WITHCURSOR` to RESP2 flat-pair shapes, and converts flat `FT.INFO` replies (including per-attribute lists) to RESP3 maps. `aredis_om/model/search_shim.py` handles the reverse direction for Valkey (flat replies on RESP3 connections → RESP3 maps) and redisvl shims. (Tested in `tests/test_protocol_compat.py`, `tests/unit/test_resp3_shim.py`, `tests/unit/test_search_shim.py`, `negotiation`, `benchmark`).

### Sync Generation (unasync)

* **Read `unasync.Rule` and `_ASYNC_TO_SYNC` before planning any change that must mirror into `redis_om/`.** unasync rewrites whole tokens only, so string keys like `".aclose()"` in `ADDITIONAL_REPLACEMENTS` never match anything. Verified dead.
* Mirror-safe tools: a bare-token rule (e.g. `"aclose_client": "close_client"`, `"AsyncMock": "MagicMock"`), a per-file string fix in `POST_SYNC_FIXES`, or `skipif(not ASYNC_MODE)` for async-only tests.
* `mock.patch("aredis_om....")` targets are string literals; unasync leaves the async prefix, so rewrite them in `POST_SYNC_FIXES`.
* Tests shared by both flavours must not call `asyncio.run(...)` directly (it becomes `asyncio.run(None)` in the mirror); use the `run_sync` helper pattern from `tests/test_lifecycle.py`.
* `redis-py` differs between flavours: the sync pool resets itself on fork, the async pool does not; sync `RedisCluster` connects eagerly, async defers to the first command. Verify against the installed redis-py before relying on either.

### Repository Structure

```text
aredis_om/                 # Async source of truth
├── model/                 # Core models, queries, migrations, rendering, escaping, encoders
├── connections.py         # Redis(Cluster) connection factories
├── lifecycle.py           # Named pool registry, ownership, fork/loop guards
├── checks.py              # Command capability checks/cache
├── _compat.py             # Pydantic v2 shims
└── util.py                # Type helpers
tests/                     # Async/benchmark tests
redis_om/ & tests_sync/    # GENERATED: Do not edit manually
make_sync.py & Makefile    # Sync generation and workflow commands
docker-compose(.cluster).yml # Single-node (6380/6381) and 6-node Cluster

```

## 2. Development Workflow

1. **Edit:** Only modify `aredis_om/` and `tests/`.
2. **Generate:** Run `make sync` to rebuild sync mirrors.
3. **Local Redis:** `docker compose up -d` → `export REDIS_OM_URL="redis://localhost:6380?decode_responses=True"`.
4. **Commands:**
* Install: `uv sync --extra dev`
* Verify: `make sync`, `make lint` (runs `ruff check`, `ruff format --check`, `mypy`).
* Test: `make test` (starts Compose → async/sync + coverage → stops Compose).
* Cluster Test: `make test_cluster` (starts both Compose files → cluster tests).
* Benchmark: `make benchmark` (runs `tests/test_performance_benchmark.py --codspeed` for local validation; CI regression tracking via `.github/workflows/codspeed.yml`).
* Direct Pytest: `uv run pytest tests/test_hash_model.py -vv` (use `-k` for filtering).


5. **Stale Tools:** `tox.ini` is not used by CI (which uses `uv` + `Makefile` directly). It still declares a `uv`-based tox env for local use but is not a gating path.

### Estimates

* Do not give a calendar range for single-writer work with nothing to wait on. State what is verified, what is not, and size only the verified part. Unverified internals (redis-py, unasync, CI) carry the risk, not the calendar.

## 3. Core Architecture

### Connections (`aredis_om/connections.py`)

* `get_redis_connection(kwargs)` returns `redis.Redis` or `redis.RedisCluster`.
* Defaults to `decode_responses=True`.
* `cluster=True` (or `true`) in URL triggers Cluster mode; `_strip_cluster_param()` sanitizes it for redis-py.

### Schema & Mapping (`aredis_om/model/model.py`)

| Python Type | RediSearch (`RediSearchFieldTypes`) |
| --- | --- |
| `bool`, `str`, Other | `TAG` |
| `int`, `float`, `Decimal`, `date`, `datetime` | `NUMERIC` |
| `str` (if `full_text_search=True`) | `TEXT` |
| `Coordinates` | `GEO` |
| Embedded Models | Recursively generated |

* **Generation Entry Points:** `[Hash|Json]Model.redisearch_schema()` and `.schema_for_fields()`.

### Data Pipelines

* **Save (Hash):** `model_dump()` → `planned_save_conversions()` (datetime→timestamp, bytes→base64, Coordinates→str, dataclass→dict, nested-model recursion in a single field-aware pass) → `jsonable_encoder()` (Decimal/UUID/Enum/set) → Redis hash.
* **Save (Json):** `model_dump()` → `planned_save_conversions()` (single pass) → `jsonable_encoder()` (Decimal/UUID/Enum/set) → Redis JSON.
* **Load (Hash):** `planned_load_conversions(for_hash=True)` (empty strings→None for optionals, base64→bytes) → Pydantic validation (handles timestamp→datetime from HGETALL strings).
* **Load (Json):** `planned_load_conversions(for_hash=False)` (timestamp→datetime, base64→bytes) → Pydantic validation.

### Query Path

* **Components:** Built via `Expression`, `NegatedExpression`, `ExpressionProxy`, `FindQuery`. Query fragments cache on instance.
* **Security:** `TokenEscaper` sanitizes RediSearch values. KNN params use `PARAMS` (non-wildcards wrapped before KNN syntax).
* **Pagination:** `FindQuery.iter_cursor()` uses `FT.AGGREGATE WITHCURSOR`, fetches models by PK (`__key`).
* **Tokens:** `FindQueryCursor.token(secret=...)` (URL-safe, preferred for web) restored via `.from_token()`.
* **JSON Fetch:** `JsonModel.get_value(pk, field_path, raw=False)` grabs single/nested values via `JSON.GET` without full doc loads. Supports `__`-separated paths or raw `$`-prefixed JSONPath.

### Bulk & Pipeline

* **Batched Fetch:** `[Hash|Json]Model.get_many(pks, pipeline=None)` uses `HGETALL` or `JSON.GET`.
* **Bulk Mutate:** `RedisModel.add()` supports pipelines. `delete_many()` chunks via `more_itertools.ichunked(..., 100)`.
* **Cluster Routing:** `_is_cluster_pipeline()` detects cluster pipelines (must queue without awaiting individual returns).

## 4. Embedded Model PK Behavior

| Behavior | `EmbeddedJsonModel` | `HashModel` (`Meta: embedded = True`) |
| --- | --- | --- |
| **Purpose** | Dedicated JSON sub-document type | Regular HashModel reused as embedded data |
| **`pk` in dump** | Always excluded | Preserved if explicitly set; excluded if null/proxy |
| **Stale `pk**` | Stripped before validation | Stripped via normal RedisModel query-proxy logic |

## 5. Recent Features & Coverage

* **Database:** Lazy `Meta.database` resolution, callable providers, runtime reassignment.
* **Core CRUD:** `Meta.default_ttl`, embedded JSON sorting (dotted/underscore paths), bulk `get_many()`, binary `bytes` round-tripping (base64), explicit pipeline composition.
* **HashModel vector fields:** `bytes` (raw blob) and `list[float]` (auto-packed per `VectorFieldOptions.TYPE`) vector fields are stored as raw binary in hashes — no JSON-array/base64 wrapping — so FLOAT16/BFLOAT16/INT8 embeddings stay compact.
* **Query Capabilities:** Enum numeric queries, NUMERIC `IN`/`NOT_IN`, custom `TAG` separators, embedded model query prefix isolation, KNN + OR syntax wrapping. The KNN clause survives `.sort_by()` / `.page()` / cursor chaining (`FindQuery.dict()` carries `knn`; sorting by the KNN score field is accepted by `validate_sort_fields`).
* **Explicit Logicals:** `Or`, `And`, `Not` now render true RediSearch syntax (`|`, space, `-`). Resolves to strings; delegates to `.query` for end-to-end `Model.find()`.
* **Cluster & Integrity:** Index health warnings (`FT.INFO`), Cluster-safe migrations, RESP3 parity (protocol-aware parsers, URL kwarg passthrough). Cluster-bus advisory: `checks.check_cluster_bus_protection(conn)` (exported from `aredis_om`) reads `cluster-bus-port-protected-mode` + `tls-cluster` (pinned to the default node, cached per client in a `WeakKeyDictionary`) and emits a one-time `UserWarning` describing the bus configuration; auto-called on first query (`FindQuery.execute`/`iter_cursor`) and in `Migrator.run()`. Motivation: Redis 8.12 flipped the directive's default to `yes`, which is a fatal startup error for unauthenticated cluster nodes — this crash-looped CI's `redis:8-alpine` cluster bootstrap. Fix lives in `docker-compose.cluster.yml` (`--cluster-bus-port-protected-mode no` per node) plus a readiness-polling `Makefile` `redis_cluster` target; docs in `docs/cluster.mdx` (§ Cluster bus security). CI's cluster runs deliberately unprotected (waived), so the advisory fires there by design.
* **Advanced Redis Features Supported:**
* *Streams:* `RedisStream` (Redis 8.2-8.10: XADD/READ/READGROUP, XACKDEL/XDELEX, CLAIM, IDMP/IDMPAUTO producer-keyed dedup with `(producer_id, idempotent_id)` + `configure_idempotency()` XCFGSET wrapper, XNACK, XREAD/XREADGROUP MAXCOUNT/MAXSIZE cumulative reply caps). Argument-level capabilities (IDMP, MAXCOUNT) are probed via side-effect-free trial commands — `COMMAND INFO` cannot see arguments (only whole commands like `xackdel`).
* *Hash TTL:* `HashModel` field TTLs (Redis 7.4+).
* *Atomic Strings:* SET IFEQ/IFNE, DELEX IFEQ, DIGEST, `msetex` (Redis 8.4+).
* *Vector Sets:* VADD/VSIM/VINFO/VCARD/VDIM/VEMB/VLINKS/VRANDMEMBER/VREM/VSETATTR/VGETATTR (Redis 8.8+).
* *Performance Tracking:* `hotkeys_snapshot` (HOTKEYS START/GET/STOP/RESET — Redis 8.6+).
* *Bitmaps:* `BitmapOps` (BITOP DIFF/DIFF1/ANDOR/ONE — Redis 8.2+).
* *Sorted Sets:* `SortedSetOps` (ZUNION/ZINTER AGGREGATE COUNT — Redis 8.8+).
* *Sets:* `SetOps` (SUNIONCARD/SDIFFCARD cardinality without materialisation — Redis 8.10+; SADDEX per-add expiry with MNX/MXX — Redis 8.12+; probe `has_saddex`).
* *Lists:* `ListOps` (LMOVEM/BLMOVEM multi-element moves with COUNT/EXACTLY selector + OBO/BULK ordering — Redis 8.10+; the grammar REQUIRES an ordering when a selector is given, enforced client-side; BLMOVEM timeout goes after WHERETO, before the selector block; probe `has_lmovem`).
* *Search Admin:* `list_index_aliases` (FT.ALIASLIST alias fan-out — search module 8.10+; probe `has_ft_aliaslist`).
* *Cluster Admin:* `ClusterAdmin` (SLOT-STATS, MIGRATION STATUS/START/STOP/ABORT/LOG — Redis 8.2+).
* *Events:* `KeyspaceEvents`, `build_flags`, `enable_keyspace_events` (Redis 2.8+). Redis 8.8+ adds flags `o` (overwritten), `c` (type_changed), `d`/`b`/`a` (module/bitmap/array categories), and the subkey channels `S`/`T`/`I`/`V` (`__subkeyspace@`, `__subkeyevent@`, `__subkeyspaceitem@`, `__subkeyspaceevent@`) with length-prefixed payload helpers (`serialize_subkeys`, `parse_subkeys`, `parse_subkeyspace_payload`, `parse_subkeyevent_payload`, channel builders). Subkey events only fire when the type class flag (`h`/`s`/`A`) is also enabled. `A` alias = `g$lshztdxea`, excludes `m`/`n`/`o`/`c`.


* **TODO Cleanup:** All TODOs resolved and documented inline (Sets explicitly unsupported, Geos use `Coordinates`, bytes in TAG are base64, `*` negation rejected, Non-IN right-hands raise `QueryNotSupportedError`, `Meta.key_separator` defaults to `:`, `verify_pipeline_response` intentionally minimal).

## 6. Class-Level `index=True`

`class Foo(Model, index=True)` enables "index everything" mode on a model. All fields default to `index=True` unless explicitly overridden with `Field(index=False)`.

**Resolution order (most specific wins):**

1. `Field(index=False)` on a specific field
2. Class-level `index=True` / `index=False`
3. Model-level defaults (numeric/date/bool → index; str without `full_text_search=True` → no index; embedded → recursive)

**Key mechanics:**
- `ModelMeta.__new__` pops `index` kwarg before calling `redisearch_schema()` so `__init_subclass__` runs after schema is frozen.
- `_meta.index_enabled = bool(class_index)` applied BEFORE `redisearch_schema()` so recursive schema generation sees it.
- `_index_explicitly_set` marker persisted via `json_schema_extra` to survive Pydantic's `FieldInfo` reconstruction on subclassing.
- `_field_index_explicitly_set()` falls back to `primary_key=True` if marker lost (Pydantic strips private attrs on subclass).
- `CLASS_INDEX_WARN_THRESHOLD = 20`: emitting `UserWarning` once per process when class-indexed model produces >20 indexed fields.
- **KNN score field collision:** `class JsonModel(index=True)` auto-indexes `embeddings_score: Optional[float] = None` as NUMERIC, but KNN query-time synthesis creates a field with the same name → `Property 'embeddings_score' already exists in schema`. Fix: mark the field `Field(index=False)` + `KNNExpression.validate_score_field_not_indexed()` runtime check raises `RedisModelError` with friendly message.

## 7. Audit Findings: Bug Fixes (2026-07)

* **`checks.py`:** `has_redisearch` strictly checks `ft.search`, removing false positives on standalone RedisJSON.
* **Pagination/Loops:** Fixed `__getitem__` cache off-by-one (`>=` to `>`). Pagination offset increments by `limit` instead of `page_size`. `FindQueryCursor.__anext__` upgraded to O(1) `collections.deque`.
* **Primary Keys:** `validate_primary_key` threshold strictly `> 2` (preserves 1 user-defined PK + 1 default inherited PK). Integer PKs correctly render as NUMERIC ranges `[5 5]` to match schema.
* **Query Parsing:** `TEXT` fields now properly run through `escaper.escape()`. `TAG` separator-split queries now correctly join with implicit-AND spaces.
* **Configuration:** Empty-string `Meta` configs (`""`) intentionally treated as "use default" (preserves inherited `{pk}` pattern).
* **Schema:** `JsonModel` inner-model field types no longer mistakenly restrict to `str`. Fixed invalid `HashModel` list mapping comment.
* **Data Integrity (Round-Tripping):**
* `List[datetime]` / `List[date]` now recurse item-by-item during load instead of returning raw timestamps.
* `List[bytes]` now decode item-by-item from base64 during load.
* `bytes` querying now properly base64-encodes and token-escapes raw queries for `EQ/NE/IN/CONTAINS/etc` to match stored DB state.


* **JSON Scanning:** `JsonModel.all_pks()` tries `_type="ReJSON-RL"` first and falls back to `_type="JSON"`; a server that rejects either type name (valkey-search rejects `JSON`) is skipped instead of aborting the scan.
* **Error Handling:** `FindQuery.delete()` now logs swallowed `ResponseError`s as `WARNING` for easier Cluster slot-debugging.
* **Valkey OSS Support:** `tests/test_oss_redis_features.py` fixture removed `Migrator().run()` (calls `FT.CREATE` which requires search modules absent on plain Valkey 9). The 9 HashModel CRUD tests now pass on both Redis and Valkey without modules.

## 7a. Valkey Compatibility (valkey 9.2 / valkey-search 1.3)

Strategy: keep the Redis command surface; add client-side shims where Valkey's wire replies or flags differ. No Valkey-specific command wrappers.

* **Reply-shape shim (`aredis_om/model/search_shim.py`):** valkey-search answers `FT.SEARCH` / `FT.AGGREGATE` / `FT.INFO` with RESP2 flat shapes even on a RESP3 connection, while redis-py picks its parser from the client `protocol` (default None → RESP3) and raises `AttributeError: 'list' object has no attribute 'items'`. `shape_aware_client()` replaces the client's `ft()` factory with `ShapeAwareSearch` / `AsyncShapeAwareSearch` subclasses that reshape flat replies to RESP3 maps in `_parse_results` **only when the client is RESP3-mode and the reply is a list**. Redis 8 map replies short-circuit on `isinstance`, so the shim is a no-op on Redis (no copies, no extra parsing). The client is modified in place (flag-guarded), keeping redisvl's `isinstance` checks valid.
* **`ensure_redisvl_shims()`:** wraps redisvl's `RedisConnectionFactory.sync_to_async_redis` (redisvl extensions derive a fresh async client from the injected sync client, which would miss the `ft()` override) and patches `SearchIndex.delete` / `AsyncSearchIndex.delete` to retry without `DD` (valkey-search rejects the flag; keys are cleared first to preserve `drop=True`). Installed from `get_redisvl_index()` and `sync_client_for_model()`; idempotent; no-op without redisvl.
* **`FT.INFO`:** `ft_info()` + `parse_ft_info_response()` shape-sniff raw replies (Valkey returns flat pairs on both protocols), convert Valkey flat attribute lists (`FLAG 0/1` pairs, nested vector `index`/`algorithm`) into Redis 8 attribute maps, and normalize nested `Index Errors`. Used by the migrator, `check_index_health`, and tests instead of `conn.ft().info()`.
* **Cursor totals:** valkey-search reports the first chunk's row count in cursor replies. `iter_cursor()` counts matches with one `FT.SEARCH ... LIMIT 0 0` when the reported total cannot be global; on Redis this extra query is skipped. `FindQueryCursor.read()` also accumulates rows and promotes `total` on exhaustion.
* **Detection:** never from `redis_version` (Valkey masks it as 7.2.4). `INFO server` has `valkey_version`; tests use `tests/_sync_redis.is_valkey_server()` and the `valkey_unsupported(...)` marker in `tests/conftest.py`.
* **Verified tallies:** valkey 9.2.0 (upstream `valkey/valkey-bundle:9.2.0-alpine`): `tests` 1999 passed / 551 skipped / 1 xfailed; valkey 9.2.1 (locally built bundle, since removed) gave the same tally. `tests_sync` last full run on Redis: 2392 passed / 144 skipped / 1 xfailed. Redis 8.12.0: `tests` 2428 / 122 and `tests_sync` 2392 / 144 (both + 1 xfailed).
* **Server gaps (tests skipped on Valkey):** GEO fields; `FT.ALIAS*`; `matched_terms()`; `SUNIONCARD`/`SDIFFCARD`; `FLOAT64` vectors; `FT.HYBRID` filter expressions; multiple `VECTOR_RANGE` predicates; `TFIDF` scorer; JSON TAG indexing of array fields (valkey-search #1575); `FT.DROPINDEX ... DD`; the 1000-index-per-server cap (full-suite runs need a fresh server). Details in `docs/upcoming_valkey.mdx`.

## 7b. Coverage Audit (2026-12)

* **`FindQuery.dict()` dropped `knn`:** `.sort_by()`, `.page()` and the `execute()` pagination loop silently removed the KNN clause (`copy()` rebuilds from `dict()`). Fixed by carrying `knn`; regression test `tests/unit/test_model_unit.py::TestKnnCopy`. Docs: `docs/queries.mdx` (§ Hybrid: KNN + filters).
* **Sync twin inherited an async `Retry`:** `_standalone_sync_twin()` copied the async pool's `redis.asyncio.retry.Retry` into the sync client — `connect()` produced un-awaited coroutines (`'_HiredisParser' object has no attribute '_reader'`). Async-flavoured `Retry` objects are now dropped before cloning. Docs: `docs/redisvl.mdx` (§ AI extensions).
* **`reset_connections()` nulled borrowed clients:** `lifecycle.client(alias)` returned `None` after a reset. Borrowed entries with `close_on_exit=False` now stay registered; a closed borrowed entry raises `RedisModelError` telling the caller to re-register. Docs: `docs/lifecycle.mdx`.
* **Coverage:** `aredis_om` 91% → **98%** (6662 stmts / 151 missed, async suite vs Redis 8.12), `model.py` 88% → 96%, `stream.py` 100%, `lifecycle.py` 96%, `ai/_connection.py` 100%. New files: `tests/unit/test_stream_unit.py`, `tests/unit/test_lifecycle_unit.py`, `tests/unit/test_model_unit.py`, `tests/test_model_coverage.py`; extended `test_ai_unit.py`, `test_ai_extensions.py`, `test_redisvl_unit.py`, `test_checks.py`, `test_migrator_unit.py`, `test_connections.py`, `test_resp3_shim.py`, `test_keyspace_events.py`, `test_observability.py`, `test_hotkeys_parse.py`.
* **Remaining 151 missed lines are verified-unreachable or flavour-only:** cluster-only branches (migrator cluster index creation, `_is_cluster_pipeline` save/expire/JSON-set paths), sync-only lines (`lifecycle._close_sockets`, the non-async half of `FindQuery.__getitem__`), Pydantic-v1 compat (`outer_type_`), `TypeError` decode fallbacks in `HashModel.get`/`get_many`, and HashModel container/embedded `schema_for_type` branches unreachable behind `__init_subclass__`'s annotation guard. `tests_sync` runs cover the sync-only lines; `make test_cluster` covers cluster lines.
* **Test hygiene:** stale-index buildup on the dev Redis (3333 accumulated from runs killed mid-suite) slows `FT.CREATE`/`FT._LIST` until full runs time out — drop all indexes + `FLUSHALL` after a killed run. `tests/unit/test_stream_unit.py` defines a local `py_test_mark_asyncio` so its sync mirror runs without pytest-asyncio warnings.

## 8. Audits (Performance & Security)

### Performance

* **Strengths:** Async-first, generated sync parity, lazy connections, query-string caching.
* **Bottleneck Risks:** `FindQuery.copy()` (rebuilds via dict; profile on large sets). ~~Datetime/bytes conversions deeply walk nested structures~~ — **addressed** (field-aware `ConversionPlan` system: `planned_save_conversions` / `planned_load_conversions` make a single pass using pre-computed per-field metadata; 1.5–4.8x speedup on conversion-only work). Legacy recursive converters remain for `get_value()` and test API.
* **Memory Risk:** `FindQuery.execute(exhaust_results=True)` paginates without max limits.
* **CI Gap:** ~~Benchmarks run but lack enforced regression thresholds.~~ Addressed — `.github/workflows/codspeed.yml` runs the benchmark suite under `pytest-codspeed` walltime mode on every push/PR with CodSpeed regression tracking.

### Security

* **Mitigations:** `TokenEscaper` sanitizes strings. Vector queries utilize `PARAMS`. Pydantic handles primary data boundaries.
* **Tooling:** CodeQL active; `ruff` + `mypy` for lint/type-checking. `uv.lock` is committed for reproducible installs.
* **State / Risks:** `model_registry` is protected by `_model_registry_lock` (`threading.RLock`) and documented as import-time-only mutation. Command capability caches use `WeakKeyDictionary` (safe at import). Local Cluster compose uses unprotected host networking (dev only). Schema migration `FT.CREATE` construction remains an internal-only path. CI actions are pinned to immutable SHAs with Dependabot monitoring.

## 9. RedisVL Integration

* **Module:** `aredis_om/redisvl.py` (async source) → `redis_om/redisvl.py` (generated). Public helpers: `to_redisvl_schema(Model)`, `get_redisvl_index(Model, async_client=True)`, `hybrid_search(index, query, timeout=None)`, `redisvl_multi_vector_search(Model, vectors, ...)`, `redisvl_sql_query(Model, sql, ...)`.
* **Optional dependency:** redisvl is NOT a hard dep — module imports cleanly without it; helpers raise a helpful `ImportError` (`_LAZY_IMPORT_MESSAGE`) only when called. Install extras: `pip install 'pyredis-om[redisvl]'` (requires `redisvl>=0.27.2`) or `'pyredis-om[redisvl-sql]'` (adds `sql-redis>=0.7.0,<1.0.0` for `redisvl_sql_query`).
* **`_fts` fidelity invariant:** `Field(full_text_search=True)` renders as dual fields (`body` TAG + `body_fts` TEXT aliased to the same source). The generated redisvl schema matches OM's `Migrator` output exactly (index name, key prefix, storage type, field names), so indexes built by either engine are interchangeable — OM queries work on redisvl-created indexes and vice versa. redisvl text queries must target the `_fts` name (`text_field_name="body_fts"`).
* **Cluster routing:** `hybrid_search()` pins `FT.HYBRID` (Redis 8.4+, redis-py 7.1+) to `get_default_node()` — an index name hashes to one slot; redisvl has no `FT.HYBRID` cluster helper of its own. Non-cluster clients delegate to `index.query()`.
* **RESP3 reply-shape matrix (verified empirically, redis-py 7.4.1 / 8.0.1 / 8.1.0 x redisvl 0.27.2 / 0.28.0 / 0.32.0):** redis-py selects the `FT.SEARCH` parser from (`protocol`, `legacy_responses`). Only **explicit `protocol=3` + legacy responses** yields the native `dict` shape redisvl cannot parse (`AttributeError: 'dict' object has no attribute 'docs'`). `protocol=None` (the redis-py 8 default — RESP3 on the wire, legacy shapes), `protocol=2`, and `protocol=3` + `legacy_responses=False` all return a `Result` with `.docs` and are passed through **unchanged**.
* **Adaptation:** for the one breaking mode, `aredis_om/ai/_connection.py::_redisvl_compatible_client` clones the client onto **redis-py's default protocol** (NOT a forced RESP2): redis-py 8.x keeps RESP3 on the wire, redis-py 7.x speaks RESP2. Detection lives in `_redisvl_native_resp3_shapes()` — it reads the connection kwargs directly (redis-py's own `get_protocol_version()` reads the same kwarg and additionally raises `AttributeError` on async clients under redis-py < 8, because `redis.commands.helpers` does not import `redis.asyncio`).
* **redisvl sync→async twin:** redisvl derives an async client from a sync one by copying `connection_pool.connection_kwargs` verbatim. redis-py stores maintenance-notification state in those kwargs on RESP3 connections, and redis-py **< 8.1**'s async `Connection` rejects them (`TypeError: AbstractConnection.__init__() got an unexpected keyword argument 'maint_notifications_config'`). `_strip_async_incompatible_pool_kwargs()` removes only the kwargs the *local* redis-py's async connection rejects (MRO scan of explicit `__init__` params).
* **async→sync twin `Retry`:** the sync twin built by `_standalone_sync_twin()` must never inherit the async client's `Retry` — it returns un-awaited coroutines in a sync connection (`'_HiredisParser' object has no attribute '_reader'`). Async-flavoured `Retry` objects are dropped before cloning; the twin gets redis-py's sync default.
* **redisvl 0.28+ strictness:** `SearchIndex` now rejects async clients (`TypeError`). `get_redisvl_index(model, async_client=False)` derives a sync twin when `Meta.database` is async.
* **redisvl 0.28→0.33 audit (2026-12):** full 44-test integration suite passes on redisvl 0.32.0; the private symbol `redisvl.index.index._convert_and_drop_empty_rows` (used by the cluster `FT.HYBRID` path) still exists with the same signature. **redisvl 0.32.0** added RESP3 reply support to `SearchIndex.query()/search()/paginate()`, but `HybridQuery`/`AggregateHybridQuery` remain unsupported on RESP3 → the default-protocol clone in `_redisvl_compatible_client` is still required (and keeps `Result` semantics uniform). 0.32.0 dropped Python 3.10 (needs >=3.11) → the extra floor stays `redisvl>=0.27.2` (py3.10 resolves 0.31.0; everything works there). 0.33.0 requires redis-py `>=6.3.0,!=8.0.0` (our pin `>=7.4.1,<9.0.0` allows 8.0.0 — the pip resolver picks a compatible redisvl). `get_redisvl_index` never closes user clients: redisvl's `owns_client` default for a `redis_client=`-passed client is "don't own" (0.28.0). New redisvl option `SemanticCache(refresh_ttl_on_hit=...)` (0.32.0) is wired through `get_semantic_cache(..., refresh_ttl_on_hit=None)` (not forwarded when unset → redisvl < 0.32 stays compatible). Version-compat docs live in `docs/redisvl.mdx` (§ RedisVL version compatibility).
* **Tests:** `tests/test_redisvl_integration.py` (+ sync mirror) — schema fidelity, lazy import, routing (mocked cluster client), end-to-end queries against an OM-migrated index, the RESP3 reply-shape matrix (`TestResp3ReplyShapeMatrix`), and the sync→async twin compatibility (`TestRedisvlSyncToAsyncTwinCompatibility`).
* **Docs:** `docs/redisvl.mdx` (shipped API, incl. a RESP2/RESP3 section), `docs/pending_features.mdx` (what is *not* natively wrapped), README feature bullet + reference link.
