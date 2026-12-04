# type: ignore
"""Unit tests for the Pydantic v2 compatibility shims in ``aredis_om._compat``."""

import pytest
from pydantic import ValidationError
from pydantic.fields import FieldInfo

from aredis_om._compat import ModelField, Undefined, use_pydantic_2_plus


def _int_field(**kwargs) -> ModelField:
    return ModelField(field_info=FieldInfo(annotation=int, **kwargs), name="count")


class TestUsePydantic2Plus:
    def test_returns_true(self):
        assert use_pydantic_2_plus() is True


class TestModelFieldProperties:
    def test_alias_falls_back_to_the_field_name(self):
        assert _int_field().alias == "count"

    @pytest.mark.filterwarnings("ignore:The 'alias' attribute:UserWarning")
    def test_explicit_alias_wins(self):
        assert _int_field(alias="Count").alias == "Count"

    def test_required_field_has_an_undefined_default(self):
        field = _int_field()
        assert field.required is True
        assert field.default is Undefined

    def test_field_with_a_default_is_not_required(self):
        field = _int_field(default=0)
        assert field.required is False
        assert field.default == 0

    def test_default_factory_is_called_for_the_default(self):
        field = ModelField(
            field_info=FieldInfo(annotation=list, default_factory=list), name="items"
        )
        assert field.get_default() == []


class TestModelFieldValidate:
    def test_returns_the_validated_value_and_no_errors(self):
        assert _int_field().validate("5") == (5, None)

    def test_applies_field_constraints(self):
        with pytest.raises(ValidationError):
            _int_field(ge=10).validate(1)

    def test_hash_is_identity(self):
        field = _int_field()
        assert hash(field) == id(field)
