import os
import re
from pathlib import Path
from typing import List

import unasync

# Modules that are intentionally async-only and must not be mirrored into
# the generated ``redis_om`` sync package.  Each entry is a path relative
# to the repo root using OS-native separators.
#
# ``integrations/fastapi_redis_sdk.py`` bridges with fastapi-redis-sdk,
# which manages ``redis.asyncio`` pools exclusively — there is no sync
# counterpart to generate.
_ASYNC_ONLY_DIRS = (os.path.join("aredis_om", "integrations"),)

# Tests that exercise async-only modules.  Listed explicitly because the
# unasync walker cannot tell from a directory alone which tests reference
# an async-only module — these are mirrored by file basename.
_ASYNC_ONLY_TEST_BASENAMES = frozenset(
    {
        # Bridge tests — would ``from redis_om.integrations import ...``
        # and fail to import because the sync mirror does not exist.
        "test_fastapi_integration.py",
        # RedisVL cluster end-to-end tests exercise the async cluster path
        # (``hybrid_search`` is async-only; redisvl's ``AsyncSearchIndex``
        # and OM's async ``JsonModel`` save/find are required). The sync
        # path would need a separate sync-``SearchIndex`` + sync-``Migrator``
        # rewrite; out of scope for the integration milestone.
        "test_redisvl_cluster.py",
    }
)

ADDITIONAL_REPLACEMENTS = {
    "aredis_om": "redis_om",
    "async_redis": "sync_redis",
    "redis.asyncio as aioredis": "redis as aioredis",
    ":tests.": ":tests_sync.",
    "pytest_asyncio": "pytest",
    "py_test_mark_asyncio": "py_test_mark_sync",
    "pytest.mark.asyncio(f)": "f",
    "pytest.mark.asyncio": "py_test_mark_sync",
    ".aclose()": ".close()",
    # unasync has a built-in rule that converts any ``Async``-prefixed
    # class name to ``Sync`` (e.g. ``AsyncMock`` → ``SyncMock``), but
    # ``SyncMock`` does not exist. Override it for the mock class used in
    # tests so the sync mirror uses ``MagicMock``.
    "AsyncMock": "MagicMock",
    # Bare tokens only: unasync matches whole tokens, so ".aclose()" never
    # matches. This rewrites every use of the async close helper.
    "aclose_client": "close_client",
}


POST_SYNC_FIXES = {
    # The async source calls ``await vectorizer.aembed(...)`` (redisvl
    # vectorizers expose both sync ``embed`` and async ``aembed``). unasync
    # strips the ``await``/``async`` keywords but cannot know that the sync
    # mirror must call ``embed`` instead of ``aembed`` — so only the
    # *generated* mirror gets the rename below. Never add a source entry
    # here: it would corrupt the async source on every ``make sync``.
    "redis_om/ai/embeddings.py": {
        "vectorizer.aembed(": "vectorizer.embed(",
    },
    # RedisVL's ``SemanticCache`` / ``EmbeddingsCache`` expose both sync
    # (``store``/``check``) and async (``astore``/``acheck``) variants.
    # The async AI extension tests ``await cache.astore(`` /
    # ``await cache.acheck(``; the sync mirror must drop ``await`` and
    # switch to the sync method names. Scoped per file so test code in
    # other files is unaffected.
    "tests_sync/test_ai_extensions.py": {
        # ``_eventually`` uses ``await asyncio.sleep(...)``; the sync mirror
        # needs the stdlib ``time`` module for the post-sync ``time.sleep``.
        "import asyncio": "import time",
        # The async mirror's deadline uses the event loop clock.
        "asyncio.get_event_loop().time()": "time.monotonic()",
        "await cache.astore(": "cache.store(",
        "await cache.acheck(": "cache.check(",
        "await cache.aset(": "cache.set(",
        "await cache.aget(": "cache.get(",
        # After unasync strips ``await``, the standalone async-method
        # call still resolves to a coroutine — swap to the sync variant.
        "cache.astore(": "cache.store(",
        "cache.acheck(": "cache.check(",
        "cache.aset(": "cache.set(",
        "cache.aget(": "cache.get(",
    },
    # Same SemanticCache sync-method rule for the redisvl benchmarks.
    "tests_sync/test_performance_benchmark.py": {
        "await cache.astore(": "cache.store(",
        "await cache.acheck(": "cache.check(",
        "cache.astore(": "cache.store(",
        "cache.acheck(": "cache.check(",
    },
    # The global ADDITIONAL_REPLACEMENTS rule misses it).
    "tests_sync/test_auto_embedding.py": {
        "conn.aclose()": "conn.close()",
    },
    # Fix Redis imports and remove async gather wrappers in cluster tests.
    "tests_sync/test_cluster_operations.py": {
        "import redis.asyncio as aioredis": "import redis as aioredis",
        "conn.aclose()": "conn.close()",
        "asyncio.gather(*tasks)": "tasks",
    },
    # Cluster vector tests: convert async polling + conn teardown to sync.
    "tests_sync/test_cluster_vectors.py": {
        "import asyncio\nimport struct\nimport time": "import struct\nimport time",
        "asyncio.sleep(": "time.sleep(",
        "import redis.asyncio as aioredis": "import redis as aioredis",
        "conn.aclose()": "conn.close()",
    },
    # RESP3 tests require sync close() instead of async aclose().
    "tests_sync/test_protocol_negotiation.py": {
        "conn.aclose()": "conn.close()",
    },
    # Cluster bus protection tests tear down with ``conn.aclose()``; the
    # global token rule can't match ``redis.asyncio as aioredis``.
    "tests_sync/test_cluster_bus_protection.py": {
        "import redis.asyncio as aioredis": "import redis as aioredis",
        "conn.aclose()": "conn.close()",
    },
    # ClusterAdmin integration tests build ``redis.asyncio`` clients and close
    # them with ``aclose()``; same per-file fixes as the other cluster files.
    "tests_sync/test_cluster_admin.py": {
        "import redis.asyncio as aioredis": "import redis as aioredis",
        "conn.aclose()": "conn.close()",
    },
    "tests_sync/test_cluster_features.py": {
        "import redis.asyncio as aioredis": "import redis as aioredis",
        "conn.aclose()": "conn.close()",
        "other.aclose()": "other.close()",
    },
    # Migrator edge-case tests build their own ``redis.asyncio`` client in
    # the ``conn`` fixture.  The sync mirror must use the sync client so
    # that ``conn.ft(...).info`` and ``execute_command`` mocks are called
    # synchronously (otherwise every await-free call returns a coroutine).
    "tests_sync/test_migration_edge_cases.py": {
        "import redis.asyncio as redis": "import redis",
        "client.aclose()": "client.close()",
        # ``AsyncMock`` is token-mapped to ``MagicMock`` globally, which
        # leaves a duplicated name in the import list.
        "from unittest.mock import MagicMock, MagicMock, patch": (
            "from unittest.mock import MagicMock, patch"
        ),
        # unasync only rewrites whole NAME/STRING tokens, so dotted patch
        # targets keep the async package name and end up patching the
        # wrong module's logger.
        "aredis_om.model.migrations.migrator": ("redis_om.model.migrations.migrator"),
        # ``AsyncMock``-only assertions have sync equivalents.
        ".assert_awaited_once()": ".assert_called_once()",
    },
    # Convert asyncio sleep to time.sleep for hotkey snapshots.
    "redis_om/hotkeys.py": {
        "import asyncio": "import time",
        "asyncio.sleep(": "time.sleep(",
    },
    # The async close helper renames to ``close_client`` via the token rule;
    # its body must then call the method that exists on the sync client.
    "redis_om/lifecycle.py": {
        "    client.aclose()": "    client.close()",
        # Sync has no event loop, so the loop-scheduling branch is dead code.
        "    if loop is not None and not loop.is_closed():\n        loop.create_task(close_client(client))\n        return": "    if False:\n        return",
    },
    # Convert polling loop from asyncio.sleep to time.monotonic/sleep.
    "redis_om/model/migrations/migrator.py": {
        "import asyncio": "import time\n",
        "asyncio.sleep(": "time.sleep(",
        "asyncio.get_event_loop().time()": "time.monotonic()",
    },
    # Convert async observability tests (sleep and task creation) to sync.
    "tests_sync/test_observability_hotkeys.py": {
        "import asyncio": "import time",
        "asyncio.sleep(": "time.sleep(",
        "task = asyncio.create_task(gen_load())": "gen_load()",
        "        task\n": "",
    },
    # Convert loop-based retry logic to use time.monotonic/sleep.
    "tests_sync/test_strawberry_integration.py": {
        "import asyncio": "import time",
        "asyncio.sleep(": "time.sleep(",
        "loop = asyncio.get_running_loop()\n    deadline = loop.time() + timeout\n    last_results: list = []\n    while loop.time() < deadline:": "deadline = time.monotonic() + timeout\n    last_results: list = []\n    while time.monotonic() < deadline:",
    },
    # Replace asyncio loop time with monotonic in alias migrator helpers.
    "tests_sync/test_migrator_alias.py": {
        "import asyncio": "import time",
        "asyncio.get_event_loop().time()": "time.monotonic()",
        "asyncio.sleep(": "time.sleep(",
    },
    # Strip background migration tasks and convert loop time to monotonic.
    "tests_sync/test_cluster_migrator_alias.py": {
        "import asyncio": "import time",
        "asyncio.get_event_loop().time()": "time.monotonic()",
        "asyncio.sleep(": "time.sleep(",
        "import redis.asyncio as aioredis": "import redis as aioredis",
        "        migration_task = asyncio.create_task(\n            Migrator(conn=redis, allow_forward_swap=True).run()\n        )": "        Migrator(conn=redis, allow_forward_swap=True).run()",
        "        migration_task\n": "",
        "conn.aclose()": "conn.close()",
    },
    # Lifecycle hook tests patch dotted targets inside string literals, which
    # unasync leaves pointing at the async package.
    "tests_sync/test_lifecycle.py": {
        "aredis_om.observability.": "redis_om.observability.",
        "aredis_om.lifecycle.": "redis_om.lifecycle.",
        "aredis_om.model.migrations.migrator.": ("redis_om.model.migrations.migrator."),
    },
    # Update docstring to reflect the sync nature of the marker.
    "tests_sync/conftest.py": {
        '    """Mark a test as async. Returns pytest.mark.asyncio(f) for decorator use."""\n': '    """No-op marker for sync tests (mirrors py_test_mark_asyncio)."""\n',
    },
    # Replace asyncio redis with sync redis to test RESP3 wire shapes.
    "tests_sync/test_from_redis_resp3.py": {
        "from redis import asyncio as aioredis": "import redis as aioredis",
    },
    # RedisVL integration: the async source exposes both index classes;
    # the sync mirror only needs SearchIndex and the sync cluster client.
    # unasync rewrites ``Async*`` → ``Sync*`` before these fixes run, so
    # they target the Sync* spellings. Order matters — the specific
    # import lines are rewritten before the general class-name ones.
    "redis_om/redisvl.py": {
        "from redis.asyncio.cluster import RedisCluster as SyncRedisCluster": "from redis.cluster import RedisCluster",
        "from redisvl.index import SyncSearchIndex, SearchIndex": "from redisvl.index import SearchIndex",
        "from redisvl.index import SyncSearchIndex": "from redisvl.index import SearchIndex",
        "SyncRedisCluster": "RedisCluster",
        "SyncSearchIndex": "SearchIndex",
        # ``__all__`` lists both index classes; the Async→Sync rewrite above
        # leaves a duplicated adjacent "SearchIndex" entry — collapse it.
        '"SearchIndex",\n    "SearchIndex",': '"SearchIndex",',
    },
    # RedisVL integration tests: same Async* → Sync* fixups as the module
    # itself, plus the lazily-constructing cluster client used to verify
    # FT.HYBRID routing without a live cluster.
    "tests_sync/test_redisvl_integration.py": {
        "from redis.asyncio.cluster import RedisCluster as SyncRedisCluster": "from redis.cluster import RedisCluster",
        "from redisvl.index import SyncSearchIndex, SearchIndex": "from redisvl.index import SearchIndex",
        "from redisvl.index import SyncSearchIndex": "from redisvl.index import SearchIndex",
        "SyncRedisCluster": "RedisCluster",
        "SyncSearchIndex": "SearchIndex",
        "conn.aclose()": "conn.close()",
    },
    # RedisVL unit tests: the lazy re-export identity test imports both index
    # classes; the sync mirror only has the sync one.
    "tests_sync/unit/test_redisvl_unit.py": {
        "from redisvl.index import SyncSearchIndex, SearchIndex": "from redisvl.index import SearchIndex",
        "SyncSearchIndex": "SearchIndex",
    },
}

# Deduplicate `import pytest` lines that unasync may produce when
# `pytest_asyncio` → `pytest` replacement overlaps with existing imports.
_DUPLICATE_IMPORT_PYTEST = "\nimport pytest\nimport pytest\n"
_DEDUPED_IMPORT_PYTEST = "\nimport pytest\n"


def _dedupe_import_pytest(content: str) -> str:
    """Remove consecutive duplicate `import pytest` lines from generated files."""
    while _DUPLICATE_IMPORT_PYTEST in content:
        content = content.replace(_DUPLICATE_IMPORT_PYTEST, _DEDUPED_IMPORT_PYTEST)
    return content


def _fix_pytest_mark_asyncio_body(content: str) -> str:
    """
    Remove `pytest.mark.asyncio` from sync test bodies and decorators.

    Since unasync converts async tests to sync tests, any remaining
    `pytest.mark.asyncio` markers will cause pytest-asyncio to raise errors.

    This function:
    - Strips `return pytest.mark.asyncio(f)` from function bodies.
    - Removes `pytest.mark.asyncio` from `pytestmark` lists and decorators.
    - Ensures sync mirrors are valid without requiring manual `POST_SYNC_FIXES`.
    """
    content = content.replace("return pytest.mark.asyncio(f)", "return f")
    # Drop individual ``pytest.mark.asyncio`` decorator lines above test
    # functions. These can appear as a single-line decorator or as one
    # entry inside a ``pytestmark = [...]`` list.
    content = re.sub(
        r"^@pytest\.mark\.asyncio\s*$\n",
        "",
        content,
        flags=re.MULTILINE,
    )
    # Drop ``    pytest.mark.asyncio,`` (with trailing comma) from inside
    # multi-line ``pytestmark`` lists. Other entries in the same list are
    # preserved.
    content = re.sub(
        r"^[ \t]*pytest\.mark\.asyncio,?[ \t]*$\n",
        "",
        content,
        flags=re.MULTILINE,
    )
    return content


def _fix_asyncio_sleep(content: str) -> str:
    """
    Transform asyncio calls into synchronous equivalents for sync mirrors.

    - Converts `asyncio.sleep(x)` to `time.sleep(x)`.
    - Rewrites `asyncio.gather(*expr)` to `[None for _ in expr]` to ensure
      iterables are executed in sync mode.
    - Removes `import asyncio` and any associated `try/except` guards if
      no `asyncio` references remain.
    - Adds `import time` when the rewrite introduced `time.sleep(...)`.
    """
    if "asyncio.sleep(" in content:
        content = content.replace("asyncio.sleep(", "time.sleep(")
        if not re.search(r"^\s*import time\s*$", content, flags=re.MULTILINE):
            content = re.sub(
                r"^(import \w+)",
                r"import time\n\1",
                content,
                count=1,
                flags=re.MULTILINE,
            )

    if "asyncio.gather(" in content:
        # Uses a balanced-paren scan to correctly identify the
        # end of `EXPR` where regex would fail on nested parentheses.
        prefix = "asyncio.gather("
        rebuilt: List[str] = []
        cursor = 0
        while True:
            idx = content.find(prefix, cursor)
            if idx < 0:
                rebuilt.append(content[cursor:])
                break
            rebuilt.append(content[cursor:idx])
            depth = 1
            i = idx + len(prefix)
            while i < len(content) and depth > 0:
                ch = content[i]
                if ch == "(":
                    depth += 1
                elif ch == ")":
                    depth -= 1
                i += 1
            inner = content[idx + len(prefix) : i - 1].lstrip()
            if inner.startswith("*"):
                inner = inner[1:].lstrip()
            # If the unpacking target is already a single parenthesised
            # expression (typical for ``*(gen_expr)``), reuse those parens
            # rather than wrapping in another set. Bare identifiers and
            # complex expressions get wrapped for safety.
            stripped = inner.strip()
            if (
                stripped.startswith("(")
                and stripped.endswith(")")
                and _is_balanced_paren_group(stripped)
            ):
                rebuilt.append(f"[None for _ in {stripped}]")
            else:
                rebuilt.append(f"[None for _ in ({inner})]")
            cursor = i
        content = "".join(rebuilt)

    # If a ``try: import asyncio / except ImportError: ...`` skip-guard is
    # present, remove it before stripping the import — otherwise the
    # ``try:`` ends up with an empty body.
    content = _strip_try_import_asyncio(content)

    # Drop ``import asyncio`` once no ``asyncio.*`` call remains. We scan
    # every line so occurrences in docstrings/comments don't count.
    still_used = False
    for line in content.splitlines():
        stripped = line.lstrip()
        if (
            stripped.startswith("#")
            or stripped.startswith('"""')
            or stripped.startswith("'''")
        ):
            continue
        if "asyncio." in line:
            still_used = True
            break
    if not still_used:
        # Remove the whole ``import asyncio`` line, including its indentation
        # — a bare ``replace("import asyncio\n", "")`` would leave the
        # leading whitespace behind and emit a whitespace-only line (W293)
        # for function-local imports.
        content = "\n".join(
            line for line in content.splitlines() if line.strip() != "import asyncio"
        ) + ("\n" if content.endswith("\n") else "")
    return content


def _is_balanced_paren_group(text: str) -> bool:
    """Return True if ``text`` is a single balanced parenthesised group.

    ``text`` is expected to start with ``(`` and end with ``)``. We verify
    that the opening paren is matched by the closing one and that no
    unmatched parens appear between them. Used to detect whether an
    ``asyncio.gather(*X)`` argument is already wrapped in a redundant
    outer paren that we can reuse.
    """
    if not (text.startswith("(") and text.endswith(")")):
        return False
    depth = 0
    for i, ch in enumerate(text):
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0 and i != len(text) - 1:
                return False
    return depth == 0


def _strip_try_import_asyncio(content: str) -> str:
    """Remove ``try: \n import asyncio \n except ImportError: <body>`` blocks.

    The ``try: import asyncio / except ImportError:`` idiom guards against
    a missing ``asyncio`` module — but asyncio is part of the stdlib on
    every Python version this project supports, so the guard is dead code
    in the sync mirror.  Removing the whole block (not just the import
    line) avoids leaving an empty ``try:`` body.
    """
    well_formed = re.compile(
        r"^(?P<indent>[ \t]*)try:\s*(?:\#[^\n]*)?\n"
        r"(?P=indent)[ \t]+import asyncio\s*(?:\#[^\n]*)?\n"
        r"(?P=indent)except ImportError:\s*(?:\#[^\n]*)?\n"
        r"(?:(?P=indent)[ \t]+[^\n]*\n?)*",
        re.MULTILINE,
    )
    new_content = well_formed.sub("", content)
    if new_content != content:
        # Collapse runs of 3+ blank lines left behind by the removal.
        new_content = re.sub(r"\n{3,}", "\n\n", new_content)
    return new_content


def apply_post_sync_fixes(repo_root: Path):
    for relative_path, replacements in POST_SYNC_FIXES.items():
        file_path = repo_root / relative_path
        if not file_path.exists():
            continue

        content = file_path.read_text()
        updated = content
        for old, new in replacements.items():
            updated = updated.replace(old, new)

        if updated != content:
            file_path.write_text(updated)

    # Global dedupe of duplicate `import pytest` and asyncio.sleep
    # normalisation across all generated sync files.
    for prefix in ("redis_om", "tests_sync"):
        target_dir = repo_root / prefix
        if not target_dir.exists():
            continue
        for file_path in target_dir.rglob("*.py"):
            content = file_path.read_text()
            updated = _dedupe_import_pytest(content)
            updated = _fix_asyncio_sleep(updated)
            updated = _fix_pytest_mark_asyncio_body(updated)
            if updated != content:
                file_path.write_text(updated)


def main():
    repo_root = Path(__file__).absolute().parent
    rules = [
        unasync.Rule(
            fromdir="/aredis_om/",
            todir="/redis_om/",
            additional_replacements=ADDITIONAL_REPLACEMENTS,
        ),
        unasync.Rule(
            fromdir="/tests/",
            todir="/tests_sync/",
            additional_replacements=ADDITIONAL_REPLACEMENTS,
        ),
    ]
    filepaths = []
    for root, _, filenames in os.walk(repo_root):
        # Skip async-only directories (e.g. the fastapi-redis-sdk bridge)
        # so that no broken sync mirror is generated.
        if any(
            root.endswith(os.sep + d) or root == str(repo_root / d)
            for d in _ASYNC_ONLY_DIRS
        ):
            continue
        for filename in filenames:
            if filename.rpartition(".")[-1] in (
                "py",
                "pyi",
            ):
                # Skip tests that target async-only modules.
                if filename in _ASYNC_ONLY_TEST_BASENAMES:
                    continue
                filepaths.append(os.path.join(root, filename))

    unasync.unasync_files(filepaths, rules)
    apply_post_sync_fixes(repo_root)


if __name__ == "__main__":
    main()
