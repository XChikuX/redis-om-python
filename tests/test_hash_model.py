# type: ignore

import abc
import dataclasses
import datetime
import decimal
import uuid
from collections import namedtuple
from typing import Dict, List, Optional, Set, Union
from unittest import mock

import pytest
import pytest_asyncio

from aredis_om import (
    Coordinates,
    Field,
    FindQueryCursor,
    GeoFilter,
    HashModel,
    Migrator,
    NotFoundError,
    QueryNotSupportedError,
    RedisModelError,
)
from tests._compat import ValidationError
from tests._sync_redis import has_redisearch

from .conftest import py_test_mark_asyncio, valkey_unsupported

if not has_redisearch():
    pytestmark = pytest.mark.skip

today = datetime.date.today()


@pytest_asyncio.fixture
async def m(key_prefix, redis):
    class BaseHashModel(HashModel, abc.ABC):
        class Meta:
            global_key_prefix = key_prefix

    class Order(BaseHashModel):
        total: decimal.Decimal
        currency: str
        created_on: datetime.datetime

    class Member(BaseHashModel):
        id: int = Field(index=True, primary_key=True)
        first_name: str = Field(index=True, case_sensitive=True)
        last_name: str = Field(index=True)
        email: str = Field(index=True)
        join_date: datetime.date
        age: int = Field(index=True, sortable=True)
        bio: str = Field(index=True, full_text_search=True)

        class Meta:
            model_key_prefix = "member"
            primary_key_pattern = ""

    await Migrator().run()

    return namedtuple("Models", ["BaseHashModel", "Order", "Member"])(
        BaseHashModel, Order, Member
    )


@pytest_asyncio.fixture
async def members(m):
    member1 = m.Member(
        id=0,
        first_name="Andrew",
        last_name="Brookins",
        email="a@example.com",
        age=38,
        join_date=today,
        bio="This is member 1 whose greatness makes him the life and soul of any party he goes to.",
    )

    member2 = m.Member(
        id=1,
        first_name="Kim",
        last_name="Brookins",
        email="k@example.com",
        age=34,
        join_date=today,
        bio="This is member 2 who can be quite anxious until you get to know them.",
    )

    member3 = m.Member(
        id=2,
        first_name="Andrew",
        last_name="Smith",
        email="as@example.com",
        age=100,
        join_date=today,
        bio="This is member 3 who is a funny and lively sort of person.",
    )
    await member1.save()
    await member2.save()
    await member3.save()

    yield member1, member2, member3


@py_test_mark_asyncio
async def test_exact_match_queries(members, m):
    member1, member2, member3 = members

    actual = await m.Member.find(m.Member.last_name == "Brookins").sort_by("age").all()
    assert actual == [member2, member1]

    actual = await m.Member.find(
        (m.Member.last_name == "Brookins") & ~(m.Member.first_name == "Andrew")
    ).all()
    assert actual == [member2]

    actual = await m.Member.find(~(m.Member.last_name == "Brookins")).all()
    assert actual == [member3]

    actual = await m.Member.find(m.Member.last_name != "Brookins").all()
    assert actual == [member3]

    actual = await (
        m.Member.find(
            (m.Member.last_name == "Brookins") & (m.Member.first_name == "Andrew")
            | (m.Member.first_name == "Kim")
        )
        .sort_by("age")
        .all()
    )
    assert actual == [member2, member1]

    actual = await m.Member.find(
        m.Member.first_name == "Kim", m.Member.last_name == "Brookins"
    ).all()
    assert actual == [member2]

    actual = await m.Member.find(m.Member.id == 0).all()
    assert actual == [member1]


@py_test_mark_asyncio
async def test_delete_non_exist(members, m):
    member1, member2, member3 = members
    actual = await m.Member.find(
        (m.Member.last_name == "Brookins") & ~(m.Member.first_name == "Andrew")
    ).all()
    assert actual == [member2]
    assert (
        1
        == await m.Member.find(
            (m.Member.last_name == "Brookins") & ~(m.Member.first_name == "Andrew")
        ).delete()
    )
    assert (
        0
        == await m.Member.find(
            (m.Member.last_name == "Brookins") & ~(m.Member.first_name == "Andrew")
        ).delete()
    )


@py_test_mark_asyncio
async def test_full_text_search_queries(members, m):
    member1, member2, member3 = members

    actual = await m.Member.find(m.Member.bio % "great").all()

    assert actual == [member1]

    actual = await m.Member.find(~(m.Member.bio % "anxious")).sort_by("age").all()

    assert actual == [member1, member3]


@py_test_mark_asyncio
@pytest.mark.xfail(strict=False)
async def test_pagination_queries(members, m):
    member1, member2, member3 = members

    actual = await m.Member.find(m.Member.last_name == "Brookins").page()

    assert actual == [member1, member2]

    actual = await m.Member.find().page(1, 1)

    assert actual == [member2]

    actual = await m.Member.find().page(0, 1)

    assert actual == [member1]


@py_test_mark_asyncio
async def test_recursive_query_resolution(members, m):
    member1, member2, member3 = members

    actual = await (
        m.Member.find(
            (m.Member.last_name == "Brookins")
            | (m.Member.age == 100) & (m.Member.last_name == "Smith")
        )
        .sort_by("age")
        .all()
    )
    assert actual == [member2, member1, member3]


@py_test_mark_asyncio
async def test_tag_queries_boolean_logic(members, m):
    member1, member2, member3 = members

    actual = await (
        m.Member.find(
            (m.Member.first_name == "Andrew") & (m.Member.last_name == "Brookins")
            | (m.Member.last_name == "Smith")
        )
        .sort_by("age")
        .all()
    )
    assert actual == [member1, member3]


@py_test_mark_asyncio
async def test_tag_queries_punctuation(m):
    member1 = m.Member(
        id=0,
        first_name="Andrew, the Michael",
        last_name="St. Brookins-on-Pier",
        email="a|b@example.com",  # NOTE: This string uses the TAG field separator.
        age=38,
        join_date=today,
        bio="This is a test user on our system.",
    )
    await member1.save()

    member2 = m.Member(
        id=1,
        first_name="Bob",
        last_name="the Villain",
        email="a|villain@example.com",  # NOTE: This string uses the TAG field separator.
        age=38,
        join_date=today,
        bio="This is a villain, they are a really bad person!",
    )
    await member2.save()

    result = await m.Member.find(m.Member.first_name == "Andrew, the Michael").first()
    assert result == member1

    result = await m.Member.find(m.Member.last_name == "St. Brookins-on-Pier").first()
    assert result == member1

    # Notice that when we index and query multiple values that use the internal
    # TAG separator for single-value exact-match fields, like an indexed string,
    # the queries will succeed. We apply a workaround that queries for the union
    # of the two values separated by the tag separator.
    results = await m.Member.find(m.Member.email == "a|b@example.com").all()
    assert results == [member1]
    results = await m.Member.find(m.Member.email == "a|villain@example.com").all()
    assert results == [member2]


@py_test_mark_asyncio
async def test_tag_queries_negation(members, m):
    member1, member2, member3 = members

    """
           ┌first_name
     NOT EQ┤
           └Andrew

    """
    query = m.Member.find(~(m.Member.first_name == "Andrew"))
    assert await query.all() == [member2]

    """
               ┌first_name
        ┌NOT EQ┤
        |      └Andrew
     AND┤
        |  ┌last_name
        └EQ┤
           └Brookins

    """
    query = m.Member.find(
        ~(m.Member.first_name == "Andrew") & (m.Member.last_name == "Brookins")
    )
    assert await query.all() == [member2]

    """
               ┌first_name
        ┌NOT EQ┤
        |      └Andrew
     AND┤
        |     ┌last_name
        |  ┌EQ┤
        |  |  └Brookins
        └OR┤
           |  ┌last_name
           └EQ┤
              └Smith
    """
    query = m.Member.find(
        ~(m.Member.first_name == "Andrew")
        & ((m.Member.last_name == "Brookins") | (m.Member.last_name == "Smith"))
    )
    assert await query.all() == [member2]

    """
                  ┌first_name
           ┌NOT EQ┤
           |      └Andrew
       ┌AND┤
       |   |  ┌last_name
       |   └EQ┤
       |      └Brookins
     OR┤
       |  ┌last_name
       └EQ┤
          └Smith
    """
    query = m.Member.find(
        ~(m.Member.first_name == "Andrew") & (m.Member.last_name == "Brookins")
        | (m.Member.last_name == "Smith")
    )
    assert await query.sort_by("age").all() == [member2, member3]

    actual = await m.Member.find(
        (m.Member.first_name == "Andrew") & ~(m.Member.last_name == "Brookins")
    ).all()
    assert actual == [member3]


@py_test_mark_asyncio
async def test_numeric_queries(members, m):
    member1, member2, member3 = members

    actual = await m.Member.find(m.Member.age == 34).all()
    assert actual == [member2]

    actual = await m.Member.find(m.Member.age > 34).sort_by("age").all()
    assert actual == [member1, member3]

    actual = await m.Member.find(m.Member.age < 35).all()
    assert actual == [member2]

    actual = await m.Member.find(m.Member.age <= 34).all()
    assert actual == [member2]

    actual = await m.Member.find(m.Member.age >= 100).all()
    assert actual == [member3]

    actual = await m.Member.find(m.Member.age != 34).sort_by("age").all()
    assert actual == [member1, member3]

    actual = await m.Member.find(~(m.Member.age == 100)).sort_by("age").all()
    assert actual == [member2, member1]

    actual = (
        await m.Member.find(m.Member.age > 30, m.Member.age < 40).sort_by("age").all()
    )
    assert actual == [member2, member1]


@py_test_mark_asyncio
async def test_sorting(members, m):
    member1, member2, member3 = members

    actual = await m.Member.find(m.Member.age > 34).sort_by("age").all()
    assert actual == [member1, member3]

    actual = await m.Member.find(m.Member.age > 34).sort_by("-age").all()
    assert actual == [member3, member1]

    with pytest.raises(QueryNotSupportedError):
        # This field does not exist.
        await m.Member.find().sort_by("not-a-real-field").all()

    with pytest.raises(QueryNotSupportedError):
        # This field is not sortable.
        await m.Member.find().sort_by("join_date").all()


@py_test_mark_asyncio
async def test_case_sensitive(members, m):
    member1, member2, member3 = members

    actual = await m.Member.find(
        m.Member.first_name == "Andrew" and m.Member.pk == member1.pk
    ).all()
    assert actual == [member1]

    actual = await m.Member.find(m.Member.first_name == "andrew").all()
    assert actual == []


def test_validates_required_fields(m):
    # Raises ValidationError: last_name is required
    with pytest.raises(ValidationError, match="last_name"):
        try:
            m.Member(id=0, first_name="Andrew", zipcode="97086", join_date=today)
        except Exception as e:
            raise e


def test_validates_field(m):
    # Raises ValidationError: join_date is not a date
    with pytest.raises(ValidationError, match="join_date"):
        m.Member(id=0, first_name="Andrew", last_name="Brookins", join_date="yesterday")


def test_validation_passes(m):
    member = m.Member(
        id=0,
        first_name="Andrew",
        last_name="Brookins",
        email="a@example.com",
        join_date=today,
        age=38,
        bio="This is the bio field.",
    )
    assert member.first_name == "Andrew"


@py_test_mark_asyncio
async def test_retrieve_first(m):
    member = m.Member(
        id=0,
        first_name="Simon",
        last_name="Prickett",
        email="s@example.com",
        join_date=today,
        age=99,
        bio="This is the bio field for this user.",
    )

    await member.save()

    member2 = m.Member(
        id=1,
        first_name="Another",
        last_name="Member",
        email="m@example.com",
        join_date=today,
        age=98,
        bio="This is the bio field for this user.",
    )

    await member2.save()

    member3 = m.Member(
        id=2,
        first_name="Third",
        last_name="Member",
        email="t@example.com",
        join_date=today,
        age=97,
        bio="This is the bio field for this user.",
    )

    await member3.save()

    first_one = await m.Member.find().sort_by("age").first()
    assert first_one == member3


@py_test_mark_asyncio
async def test_saves_model_and_creates_pk(m):
    member = m.Member(
        id=0,
        first_name="Andrew",
        last_name="Brookins",
        email="a@example.com",
        join_date=today,
        age=38,
        bio="This is the bio field for this user.",
    )
    # Save a model instance to Redis
    await member.save()

    member2 = await m.Member.get(pk=member.id)
    assert member2 == member


@py_test_mark_asyncio
async def test_get_restores_missing_pk_from_requested_key(m):
    member = m.Member(
        id=10,
        first_name="Andrew",
        last_name="Brookins",
        email="a@example.com",
        join_date=today,
        age=38,
        bio="This is the bio field for this user.",
    )
    await member.save()
    await m.Member.db().hdel(member.key(), "pk")

    reloaded = await m.Member.get(member.id)

    assert reloaded.id == member.id
    assert reloaded.pk == str(member.id)


@py_test_mark_asyncio
async def test_get_many_restores_missing_pks_from_requested_keys(m):
    members = [
        m.Member(
            id=20,
            first_name="Andrew",
            last_name="Brookins",
            email="a@example.com",
            join_date=today,
            age=38,
            bio="This is the bio field for this user.",
        ),
        m.Member(
            id=21,
            first_name="Kim",
            last_name="Brookins",
            email="k@example.com",
            join_date=today,
            age=34,
            bio="This is another bio field for this user.",
        ),
    ]
    for member in members:
        await member.save()
        await m.Member.db().hdel(member.key(), "pk")

    reloaded = await m.Member.get_many([member.id for member in members])

    assert [member.id for member in reloaded] == [20, 21]
    assert [member.pk for member in reloaded] == ["20", "21"]


@py_test_mark_asyncio
async def test_get_restores_missing_pk_for_custom_primary_key_hash_model(
    key_prefix, redis
):
    class Customer(HashModel):
        id: str = Field(primary_key=True, index=True)
        name: str

        class Meta:
            global_key_prefix = key_prefix
            database = redis

    await Migrator().run()

    customer = Customer(id="customer-1", name="Ada")
    await customer.save()
    await Customer.db().hdel(customer.key(), "pk")

    reloaded = await Customer.get(customer.id)

    assert reloaded.id == customer.id
    assert reloaded.pk == customer.id


@py_test_mark_asyncio
async def test_all_pks(m):
    member = m.Member(
        id=0,
        first_name="Simon",
        last_name="Prickett",
        email="s@example.com",
        join_date=today,
        age=97,
        bio="This is a test user to be deleted.",
    )

    await member.save()

    member1 = m.Member(
        id=1,
        first_name="Andrew",
        last_name="Brookins",
        email="a@example.com",
        join_date=today,
        age=38,
        bio="This is a test user to be deleted.",
    )

    await member1.save()

    pk_list = []
    async for pk in await m.Member.all_pks():
        pk_list.append(pk)

    assert sorted(pk_list) == ["0", "1"]


@py_test_mark_asyncio
async def test_all_pks_passes_count(m):
    key_prefix = m.Member.make_key(m.Member._meta.primary_key_pattern.format(pk=""))

    async def scan_results():
        yield f"{key_prefix}0"
        yield f"{key_prefix}1"

    db = mock.Mock()
    db.scan_iter.return_value = scan_results()

    with mock.patch.object(m.Member, "db", return_value=db):
        pk_list = []
        async for pk in await m.Member.all_pks(count=500):
            pk_list.append(pk)

    db.scan_iter.assert_called_once_with(f"{key_prefix}*", _type="HASH", count=500)
    assert pk_list == ["0", "1"]


@py_test_mark_asyncio
async def test_all_pks_with_complex_pks(key_prefix):
    class City(HashModel):
        name: str

        class Meta:
            global_key_prefix = key_prefix
            model_key_prefix = "city"

    city1 = City(
        pk="ca:on:toronto",
        name="Toronto",
    )

    await city1.save()

    city2 = City(
        pk="ca:qc:montreal",
        name="Montreal",
    )

    await city2.save()

    pk_list = []
    async for pk in await City.all_pks():
        pk_list.append(pk)

    assert sorted(pk_list) == ["ca:on:toronto", "ca:qc:montreal"]


@py_test_mark_asyncio
async def test_delete(m):
    member = m.Member(
        id=0,
        first_name="Simon",
        last_name="Prickett",
        email="s@example.com",
        join_date=today,
        age=97,
        bio="This is a test user to be deleted.",
    )

    await member.save()
    response = await m.Member.delete(pk=member.id)
    assert response == 1


@py_test_mark_asyncio
async def test_expire(m):
    member = m.Member(
        id=0,
        first_name="Expire",
        last_name="Test",
        email="e@example.com",
        join_date=today,
        age=93,
        bio="This is a test user for expiry",
    )

    await member.save()
    await member.expire(60)

    ttl = await m.Member.db().ttl(member.key())
    assert ttl > 0


@py_test_mark_asyncio
async def test_default_ttl_is_applied_to_bulk_hash_add(m):
    class CachedMember(m.BaseHashModel):
        name: str = Field(index=True)

        class Meta:
            default_ttl = 120

    await Migrator().run()

    first = CachedMember(name="alpha")
    second = CachedMember(name="beta")

    assert await CachedMember.add([first, second]) == [first, second]
    assert 0 < await CachedMember.db().ttl(first.key()) <= 120
    assert 0 < await CachedMember.db().ttl(second.key()) <= 120


def test_raises_error_with_embedded_models(m):
    class Address(m.BaseHashModel):
        address_line_1: str
        address_line_2: Optional[str]
        city: str
        country: str
        postal_code: str

    with pytest.raises(RedisModelError):

        class InvalidMember(m.BaseHashModel):
            name: str = Field(index=True)
            address: Address


def test_raises_error_with_dataclasses(m):
    @dataclasses.dataclass
    class Address:
        address_line_1: str

    with pytest.raises(RedisModelError):

        class InvalidMember(m.BaseHashModel):
            address: Address


def test_raises_error_with_dicts(m):
    with pytest.raises(RedisModelError):

        class InvalidMember(m.BaseHashModel):
            address: Dict[str, str]


def test_raises_error_with_sets(m):
    with pytest.raises(RedisModelError):

        class InvalidMember(m.BaseHashModel):
            friend_ids: Set[str]


def test_raises_error_with_lists(m):
    with pytest.raises(RedisModelError):

        class InvalidMember(m.BaseHashModel):
            friend_ids: List[str]


@py_test_mark_asyncio
async def test_saves_many(m):
    member1 = m.Member(
        id=0,
        first_name="Andrew",
        last_name="Brookins",
        email="a@example.com",
        join_date=today,
        age=38,
        bio="This is the user bio.",
    )
    member2 = m.Member(
        id=1,
        first_name="Kim",
        last_name="Brookins",
        email="k@example.com",
        join_date=today,
        age=34,
        bio="This is the bio for Kim.",
    )
    members = [member1, member2]
    result = await m.Member.add(members)
    assert result == [member1, member2]

    assert await m.Member.get(pk=member1.id) == member1
    assert await m.Member.get(pk=member2.id) == member2


@py_test_mark_asyncio
async def test_delete_many(m):
    member1 = m.Member(
        id=0,
        first_name="Andrew",
        last_name="Brookins",
        email="a@example.com",
        join_date=today,
        age=38,
        bio="This is the user bio.",
    )
    member2 = m.Member(
        id=1,
        first_name="Kim",
        last_name="Brookins",
        email="k@example.com",
        join_date=today,
        age=34,
        bio="This is the bio for Kim.",
    )
    members = [member1, member2]
    result = await m.Member.add(members)
    assert result == [member1, member2]
    result = await m.Member.delete_many(members)
    assert result == 2
    with pytest.raises(NotFoundError):
        await m.Member.get(pk=member1.key())


@py_test_mark_asyncio
async def test_updates_a_model(members, m):
    member1, member2, member3 = members
    await member1.update(last_name="Smith")
    member = await m.Member.get(member1.id)
    assert member.last_name == "Smith"


@py_test_mark_asyncio
async def test_paginate_query(members, m):
    member1, member2, member3 = members
    actual = await m.Member.find().sort_by("age").all(batch_size=1)
    assert actual == [member2, member1, member3]


@py_test_mark_asyncio
async def test_iter_cursor_pages_hash_results(members, m):
    member1, member2, member3 = members

    cursor = await m.Member.find().sort_by("age").iter_cursor(count=1)

    assert cursor.total == 3
    assert await cursor.read() == [member2]
    assert await cursor.read() == [member1]
    assert await cursor.read() == [member3]
    assert await cursor.read() == []
    assert cursor.exhausted


@py_test_mark_asyncio
async def test_iter_cursor_rejects_non_positive_count(members, m):
    with pytest.raises(ValueError, match="greater than zero"):
        await m.Member.find().iter_cursor(count=0)


@py_test_mark_asyncio
async def test_iter_cursor_token_round_trip(members, m):
    cursor = await m.Member.find().sort_by("age").iter_cursor(count=1)

    token = cursor.token(secret="test-secret")
    resumed_cursor = FindQueryCursor.from_token(m.Member, token, secret="test-secret")

    assert resumed_cursor.index_name == cursor.index_name
    assert resumed_cursor.cursor_id == cursor.cursor_id
    assert resumed_cursor.count == cursor.count
    with pytest.raises(ValueError, match="signature is invalid"):
        FindQueryCursor.from_token(m.Member, token, secret="wrong-secret")

    await cursor.close()


@py_test_mark_asyncio
async def test_access_result_by_index_cached(members, m):
    member1, member2, member3 = members
    query = m.Member.find().sort_by("age")
    # Load the cache, throw away the result.
    assert query._model_cache == []
    await query.execute()
    assert query._model_cache == [member2, member1, member3]

    # Access an item that should be in the cache.
    with mock.patch.object(query.model, "db") as mock_db:
        assert await query.get_item(0) == member2
        assert not mock_db.called


@py_test_mark_asyncio
async def test_access_result_by_index_not_cached(members, m):
    member1, member2, member3 = members
    query = m.Member.find().sort_by("age")

    # Assert that we don't have any models in the cache yet -- we
    # haven't made any requests of Redis.
    assert query._model_cache == []
    assert await query.get_item(0) == member2
    assert await query.get_item(1) == member1
    assert await query.get_item(2) == member3


def test_schema(m):
    class Address(m.BaseHashModel):
        a_string: str = Field(index=True)
        a_full_text_string: str = Field(index=True, full_text_search=True)
        an_integer: int = Field(index=True, sortable=True)
        a_float: float = Field(index=True)
        another_integer: int
        another_float: float

    # We need to build the key prefix because it will differ based on whether
    # these tests were copied into the tests_sync folder and unasynce'd.
    key_prefix = Address.make_key(Address._meta.primary_key_pattern.format(pk=""))
    assert (
        Address.redisearch_schema()
        == f"ON HASH PREFIX 1 {key_prefix} SCHEMA pk TAG SEPARATOR | a_string TAG SEPARATOR | a_full_text_string TAG SEPARATOR | a_full_text_string AS a_full_text_string_fts TEXT an_integer NUMERIC SORTABLE a_float NUMERIC"
    )


@py_test_mark_asyncio
async def test_primary_key_model_error(m):
    class Customer(m.BaseHashModel):
        id: int = Field(primary_key=True, index=True)
        first_name: str = Field(primary_key=True, index=True)
        last_name: str
        bio: Optional[str]

    await Migrator().run()

    with pytest.raises(
        RedisModelError, match="You must define only one primary key for a model"
    ):
        _ = Customer(
            id=0,
            first_name="Mahmoud",
            last_name="Harmouch",
            bio="Python developer, wanna work at Redis, Inc.",
        )


@py_test_mark_asyncio
async def test_primary_pk_exists(m):
    class Customer1(m.BaseHashModel):
        id: int
        first_name: str
        last_name: str
        bio: Optional[str]

    class Customer2(m.BaseHashModel):
        id: int = Field(primary_key=True, index=True)
        first_name: str
        last_name: str
        bio: Optional[str]

    await Migrator().run()

    customer = Customer1(
        id=0,
        first_name="Mahmoud",
        last_name="Harmouch",
        bio="Python developer, wanna work at Redis, Inc.",
    )

    assert "pk" in customer.model_fields

    customer = Customer2(
        id=1,
        first_name="Kim",
        last_name="Brookins",
        bio="This is member 2 who can be quite anxious until you get to know them.",
    )

    # With a custom primary key (`id`), the inherited `pk` field remains in
    # model_fields so that pydantic can auto-generate a ULID for it (enabling
    # queries like Model.pk == instance.pk).  What changes is that the model's
    # *primary key metadata* points to the custom field, not to "pk".
    assert Customer2._meta.primary_key.name == "id"
    assert customer.pk is not None  # auto-generated ULID


@py_test_mark_asyncio
async def test_count(members, m):
    # member1, member2, member3 = members
    actual_count = await m.Member.find(
        (m.Member.first_name == "Andrew") & (m.Member.last_name == "Brookins")
        | (m.Member.last_name == "Smith")
    ).count()
    assert actual_count == 2

    actual_count = await m.Member.find(
        m.Member.first_name == "Kim", m.Member.last_name == "Brookins"
    ).count()
    assert actual_count == 1


@py_test_mark_asyncio
async def test_type_with_union(members, m):
    class TypeWithUnion(m.BaseHashModel):
        field: Union[str, int]

    twu_str = TypeWithUnion(field="hello world")
    res = await twu_str.save()
    assert res.pk == twu_str.pk
    twu_str_rematerialized = await TypeWithUnion.get(twu_str.pk)
    assert (
        isinstance(twu_str_rematerialized.field, str)
        and twu_str_rematerialized.pk == twu_str.pk
    )

    twu_int = TypeWithUnion(field=42)
    await twu_int.save()
    twu_int_rematerialized = await TypeWithUnion.get(twu_int.pk)

    # Note - we will not be able to automatically serialize an int back to this union type,
    # since as far as we know from Redis this item is a string
    assert twu_int_rematerialized.pk == twu_int.pk


@py_test_mark_asyncio
async def test_type_with_uuid(key_prefix):
    class TypeWithUuid(HashModel):
        uuid: uuid.UUID

        class Meta:
            global_key_prefix = key_prefix

    item = TypeWithUuid(uuid=uuid.uuid4())

    await item.save()


@py_test_mark_asyncio
async def test_xfix_queries(members, m):
    member1, member2, member3 = members

    result = await m.Member.find(
        m.Member.first_name.startswith("And") and m.Member.last_name == "Brookins"
    ).first()
    assert result.last_name == "Brookins"

    result = await m.Member.find(
        m.Member.last_name.endswith("ins") and m.Member.last_name == "Brookins"
    ).first()
    assert result.last_name == "Brookins"

    result = await m.Member.find(
        m.Member.last_name.contains("ook") and m.Member.last_name == "Brookins"
    ).first()
    assert result.last_name == "Brookins"

    result = await m.Member.find(
        m.Member.bio % "great*" and m.Member.first_name == "Andrew"
    ).first()
    assert result.first_name == "Andrew"

    result = await m.Member.find(
        m.Member.bio % "*rty" and m.Member.first_name == "Andrew"
    ).first()
    assert result.first_name == "Andrew"

    result = await m.Member.find(
        m.Member.bio % "*eat*" and m.Member.first_name == "Andrew"
    ).first()
    assert result.first_name == "Andrew"


@py_test_mark_asyncio
async def test_none(key_prefix):
    class ModelWithNoneDefault(HashModel):
        test: Optional[str] = Field(index=True, default=None)

        class Meta:
            global_key_prefix = key_prefix

    class ModelWithStringDefault(HashModel):
        test: Optional[str] = Field(index=True, default="None")

        class Meta:
            global_key_prefix = key_prefix

    await Migrator().run()

    a = ModelWithNoneDefault()
    await a.save()
    res = await ModelWithNoneDefault.find(ModelWithNoneDefault.pk == a.pk).first()
    assert res.test is None

    b = ModelWithStringDefault()
    await b.save()
    res = await ModelWithStringDefault.find(ModelWithStringDefault.pk == b.pk).first()
    assert res.test == "None"


@py_test_mark_asyncio
async def test_update_validation(key_prefix):
    class TestUpdate(HashModel):
        name: str
        age: int

        class Meta:
            global_key_prefix = key_prefix

    await Migrator().run()
    t = TestUpdate(name="steve", age=34)
    await t.save()
    update_dict = dict()
    update_dict["age"] = "cat"

    with pytest.raises(ValidationError):
        await t.update(**update_dict)

    rematerialized = await TestUpdate.find(TestUpdate.pk == t.pk).first()
    assert rematerialized.age == 34


@py_test_mark_asyncio
async def test_literals(key_prefix):
    from typing import Literal

    class TestLiterals(HashModel):
        flavor: Literal["apple", "pumpkin"] = Field(index=True, default="apple")

        class Meta:
            global_key_prefix = key_prefix

    schema = TestLiterals.redisearch_schema()

    expected_schema_prefix = TestLiterals.make_key(
        TestLiterals._meta.primary_key_pattern.format(pk="")
    )
    assert schema == (
        f"ON HASH PREFIX 1 {expected_schema_prefix} SCHEMA pk TAG SEPARATOR | flavor TAG SEPARATOR |"
    )
    await Migrator().run()

    item = TestLiterals(flavor="pumpkin")
    await item.save()
    rematerialized = await TestLiterals.find(TestLiterals.flavor == "pumpkin").first()
    assert rematerialized.pk == item.pk


@valkey_unsupported("GEO fields")
@py_test_mark_asyncio
async def test_can_search_on_coordinates(key_prefix, redis):
    class Location(HashModel, index=True):
        coordinates: Coordinates = Field(index=True)

        class Meta:
            global_key_prefix = key_prefix
            database = redis

    await Migrator().run()

    latitude = 45.5231
    longitude = -122.6765

    loc = Location(coordinates=(latitude, longitude))

    await loc.save()

    rematerialized: Location = await Location.find(
        Location.coordinates
        == GeoFilter(longitude=longitude, latitude=latitude, radius=10, unit="mi")
    ).first()

    assert rematerialized.pk == loc.pk
    assert rematerialized.coordinates.latitude == latitude
    assert rematerialized.coordinates.longitude == longitude


@valkey_unsupported("GEO fields")
@py_test_mark_asyncio
async def test_does_not_return_coordinates_if_outside_radius(key_prefix, redis):
    class Location(HashModel, index=True):
        coordinates: Coordinates = Field(index=True)

        class Meta:
            global_key_prefix = key_prefix
            database = redis

    await Migrator().run()

    latitude = 45.5231
    longitude = -122.6765

    loc = Location(coordinates=(latitude, longitude))

    await loc.save()

    with pytest.raises(NotFoundError):
        await Location.find(
            Location.coordinates
            == GeoFilter(longitude=0, latitude=0, radius=0.1, unit="mi")
        ).first()


@valkey_unsupported("GEO fields")
@py_test_mark_asyncio
async def test_does_not_return_coordinates_if_location_is_none(key_prefix, redis):
    class Location(HashModel, index=True):
        coordinates: Optional[Coordinates] = Field(index=True)

        class Meta:
            global_key_prefix = key_prefix
            database = redis

    await Migrator().run()

    loc = Location(coordinates=None)

    await loc.save()

    with pytest.raises(NotFoundError):
        await Location.find(
            Location.coordinates
            == GeoFilter(longitude=0, latitude=0, radius=0.1, unit="mi")
        ).first()


@valkey_unsupported("GEO fields")
@py_test_mark_asyncio
async def test_can_search_on_multiple_fields_with_geo_filter(key_prefix, redis):
    class Location(HashModel, index=True):
        coordinates: Coordinates = Field(index=True)
        name: str = Field(index=True)

        class Meta:
            global_key_prefix = key_prefix
            database = redis

    await Migrator().run()

    latitude = 45.5231
    longitude = -122.6765

    loc1 = Location(coordinates=(latitude, longitude), name="Portland")
    # Offset by 0.01 degrees (~1.1 km at this latitude) to create a nearby location
    # This ensures "Nearby" is within the 10 mile search radius but not at the exact same location
    loc2 = Location(coordinates=(latitude + 0.01, longitude + 0.01), name="Nearby")

    await loc1.save()
    await loc2.save()

    rematerialized: List[Location] = await Location.find(
        (
            Location.coordinates
            == GeoFilter(longitude=longitude, latitude=latitude, radius=10, unit="mi")
        )
        & (Location.name == "Portland")
    ).all()

    assert len(rematerialized) == 1
    assert rematerialized[0].pk == loc1.pk


@py_test_mark_asyncio
async def test_bytes_field_with_binary_data(key_prefix, redis):
    """Test storing/retrieving non-UTF8 bytes data in HashModel (#783)."""

    class BaseHashModel(HashModel, abc.ABC):
        class Meta:
            global_key_prefix = key_prefix
            database = redis

    class BinaryData(BaseHashModel, index=True):
        name: str = Field(index=True)
        data: bytes
        optional_data: Optional[bytes] = None

    await Migrator().run()

    png_header = b"\x89PNG\r\n\x1a\n"
    binary_data = b"\x00\x01\x02\x03\xff\xfe\xfd\xfc"

    doc1 = BinaryData(name="png_header", data=png_header)
    doc2 = BinaryData(name="binary_data", data=binary_data)
    doc3 = BinaryData(name="with_optional", data=png_header, optional_data=binary_data)
    doc4 = BinaryData(name="none_optional", data=png_header, optional_data=None)

    await doc1.save()
    await doc2.save()
    await doc3.save()
    await doc4.save()

    retrieved1 = await BinaryData.get(doc1.pk)
    assert retrieved1.name == "png_header"
    assert retrieved1.data == png_header

    retrieved2 = await BinaryData.get(doc2.pk)
    assert retrieved2.name == "binary_data"
    assert retrieved2.data == binary_data

    retrieved3 = await BinaryData.get(doc3.pk)
    assert retrieved3.name == "with_optional"
    assert retrieved3.data == png_header
    assert retrieved3.optional_data == binary_data

    retrieved4 = await BinaryData.get(doc4.pk)
    assert retrieved4.name == "none_optional"
    assert retrieved4.data == png_header
    assert retrieved4.optional_data is None


@py_test_mark_asyncio
async def test_optional_bytes_field(key_prefix, redis):
    """Test Optional[bytes] with None and binary data in HashModel (#783)."""

    class BaseHashModel(HashModel, abc.ABC):
        class Meta:
            global_key_prefix = key_prefix
            database = redis

    class OptionalBinaryModel(BaseHashModel, index=True):
        name: str = Field(index=True)
        data: Optional[bytes] = None

    await Migrator().run()

    doc1 = OptionalBinaryModel(name="none_value", data=None)
    await doc1.save()

    retrieved1 = await OptionalBinaryModel.get(doc1.pk)
    assert retrieved1.name == "none_value"
    assert retrieved1.data is None

    binary_content = b"\x89\x50\x4e\x47\x0d\x0a\x1a\x0a"
    doc2 = OptionalBinaryModel(name="binary_value", data=binary_content)
    await doc2.save()

    retrieved2 = await OptionalBinaryModel.get(doc2.pk)
    assert retrieved2.name == "binary_value"
    assert retrieved2.data == binary_content


@py_test_mark_asyncio
async def test_configurable_key_separator(key_prefix):
    """``Meta.key_separator`` overrides the default ``":"`` in index_name."""

    class DefaultSeparatorModel(HashModel):
        name: str

        class Meta:
            global_key_prefix = key_prefix
            model_key_prefix = "sep-default"

    assert DefaultSeparatorModel._meta.key_separator == ":"
    assert DefaultSeparatorModel._meta.index_name == f"{key_prefix}:sep-default:index"

    class CustomSeparatorModel(HashModel):
        name: str

        class Meta:
            global_key_prefix = key_prefix
            model_key_prefix = "sep-custom"
            key_separator = "/"

    assert CustomSeparatorModel._meta.key_separator == "/"
    assert CustomSeparatorModel._meta.index_name == f"{key_prefix}/sep-custom/index"


@py_test_mark_asyncio
async def test_configurable_key_separator_inherited(key_prefix):
    """Subclasses inherit the parent ``Meta.key_separator``."""

    class Parent(HashModel):
        class Meta:
            global_key_prefix = key_prefix
            model_key_prefix = "parent"
            key_separator = "."

    class Child(Parent):
        class Meta:
            model_key_prefix = "child"

    assert Child._meta.key_separator == "."
    assert Child._meta.index_name == f"{key_prefix}.child.index"
