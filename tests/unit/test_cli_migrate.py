# type: ignore
"""Unit tests for the ``migrate`` CLI wrapper."""

import pytest

from aredis_om.model.cli import migrate as cli_migrate_module
from aredis_om.model.cli.migrate import _run_migrations, migrate


def py_test_mark_asyncio(f):
    return pytest.mark.asyncio(f)


class _FakeMigrator:
    """Stand-in for ``Migrator`` with scripted migrations and ``run()`` results."""

    migrations = []
    run_results = []

    def __init__(self, module=None):
        self.module = module
        self.run_calls = []

    async def detect_migrations(self):
        self.migrations = list(_FakeMigrator.migrations)

    async def run(self, dry_run=False):
        self.run_calls.append({"dry_run": dry_run})
        return _FakeMigrator.run_results.pop(0)


@pytest.fixture
def fake_migrator(monkeypatch):
    _FakeMigrator.migrations = []
    _FakeMigrator.run_results = []
    created = []

    def factory(module=None):
        migrator = _FakeMigrator(module)
        created.append(migrator)
        return migrator

    monkeypatch.setattr(cli_migrate_module, "Migrator", factory)
    return created


class TestRunMigrations:
    @py_test_mark_asyncio
    async def test_dry_run_reports_without_prompting(self, fake_migrator, monkeypatch):
        _FakeMigrator.migrations = ["CREATE idx"]
        _FakeMigrator.run_results = ["CREATE idx"]

        def unexpected_prompt(prompt):
            raise AssertionError(f"unexpected prompt: {prompt}")

        monkeypatch.setattr("builtins.input", unexpected_prompt)

        assert await _run_migrations("pkg.models", dry_run=True) == "CREATE idx"
        assert fake_migrator[0].module == "pkg.models"
        assert fake_migrator[0].run_calls == [{"dry_run": True}]

    @py_test_mark_asyncio
    async def test_confirmation_runs_the_migrations(self, fake_migrator, monkeypatch):
        _FakeMigrator.migrations = ["CREATE idx"]
        _FakeMigrator.run_results = ["done"]
        monkeypatch.setattr("builtins.input", lambda prompt: "y")

        assert await _run_migrations("pkg.models") == "done"
        assert fake_migrator[0].run_calls == [{"dry_run": False}]

    @py_test_mark_asyncio
    async def test_declining_leaves_the_migrations_unapplied(
        self, fake_migrator, monkeypatch
    ):
        _FakeMigrator.migrations = ["CREATE idx"]
        monkeypatch.setattr("builtins.input", lambda prompt: "n")

        assert await _run_migrations("pkg.models") is None
        assert fake_migrator[0].run_calls == []

    @py_test_mark_asyncio
    async def test_no_pending_migrations_does_not_prompt(
        self, fake_migrator, monkeypatch
    ):
        def unexpected_prompt(prompt):
            raise AssertionError(f"unexpected prompt: {prompt}")

        monkeypatch.setattr("builtins.input", unexpected_prompt)

        assert await _run_migrations("pkg.models") is None
        assert fake_migrator[0].run_calls == []


class TestMigrateCommand:
    def test_awaits_the_underlying_coroutine(self, fake_migrator):
        _FakeMigrator.migrations = ["CREATE idx"]
        _FakeMigrator.run_results = ["applied"]

        assert migrate.callback(module="pkg.models", dry_run=True) == "applied"
        assert fake_migrator[0].run_calls == [{"dry_run": True}]

    def test_a_plain_result_is_returned_as_is(self, monkeypatch):
        monkeypatch.setattr(
            cli_migrate_module, "_run_migrations", lambda module, dry_run=False: "plain"
        )
        assert migrate.callback(module="pkg.models", dry_run=True) == "plain"
