import pytest

from falkordb.helpers import quote_string, stringify_param_value


@pytest.mark.parametrize(
    "value,expected",
    [
        ("", '""'),
        ("plain", '"plain"'),
        ('a"b\\c', '"a\\"b\\\\c"'),
        ("a\x00b", '"a\\u0000b"'),
        (b"a\x00b", '"a\\u0000b"'),
    ],
)
def test_quote_string(value, expected):
    assert quote_string(value) == expected


def test_stringify_nested_nul_byte():
    value = {"items": ["a\x00b"]}
    assert stringify_param_value(value) == '{`items`:["a\\u0000b"]}'
