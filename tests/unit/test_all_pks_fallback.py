"""Unit tests for the ``all_pks`` JSON type-name fallback.

Valkey's SCAN rejects the ``JSON`` type name (it only knows ``ReJSON-RL``),
while Redis 8 accepts ``JSON`` and may reject ``ReJSON-RL``. The scan must
tolerate an unknown type name instead of failing.
"""

import pytest
from redis import ResponseError

from aredis_om import Field, JsonModel


def py_test_mark_asyncio(f):
    return pytest.mark.asyncio(f)


class UnknownTypeDB:
    def __init__(self, reject):
        self.reject = reject
        self.types = []

    def scan_iter(self, pattern, _type=None, **kwargs):
        self.types.append(_type)

        async def gen():
            if _type == self.reject:
                raise ResponseError(f"unknown type name '{_type}'")
            return
            yield  # pragma: no cover - makes gen an async generator

        return gen()


@py_test_mark_asyncio
async def test_all_pks_skips_type_name_rejected_by_server():
    db = UnknownTypeDB(reject="JSON")

    class Doc(JsonModel):
        name: str = Field(index=True)

        class Meta:
            database = db

    pks = [pk async for pk in await Doc.all_pks()]

    assert pks == []
    assert db.types == ["ReJSON-RL", "JSON"]


@py_test_mark_asyncio
async def test_all_pks_uses_first_type_name_when_it_matches():
    db = UnknownTypeDB(reject="JSON")

    class Doc2(JsonModel):
        name: str = Field(index=True)

        class Meta:
            database = db

    def scan_iter(pattern, _type=None, **kwargs):
        db.types.append(_type)

        async def gen():
            yield b"redis-om:testing:fallback:1"

        return gen()

    db.scan_iter = scan_iter

    pks = [pk async for pk in await Doc2.all_pks()]

    assert len(pks) == 1 and pks[0].endswith("1")
    assert db.types == ["ReJSON-RL"]
