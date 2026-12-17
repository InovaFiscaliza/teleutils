"""Regression tests for numeric and alphanumeric CNPJ validation.

Check digits were computed independently with the official weight tables
(5,4,3,2,9,8,7,6,5,4,3,2 and 6,5,4,3,2,9,8,7,6,5,4,3,2), not with the
implementation under test.
"""

import pytest

from teleutils import preprocessing
from teleutils.preprocessing.utils import is_valid_cnpj


@pytest.mark.parametrize(
    "cnpj",
    [
        "11222333000181",
        "11.222.333/0001-81",
        " 11.222.333/0001-81 ",
        "11222333000181É",  # characters outside 0-9/A-Z are stripped
        11222333000181,
        "00000000000191",
        "00.000.000/0001-91",
        191,  # leading zeros restored for all-digit input
        "11444777000161",
        "00623904000173",
        "00000001000136",
        "12ABC34501DE35",
        "12abc34501de35",
        "12.ABC.345/01DE-35",
        "ABCDEFGHIJKL80",
        "0A1B2C3D4E5F23",
        "Z9Y8X7W6V5U429",
    ],
)
def test_valid_cnpj(cnpj):
    assert is_valid_cnpj(cnpj) is True


@pytest.mark.parametrize(
    "cnpj",
    [
        "11222333000180",  # wrong second check digit
        "11222333000171",  # wrong first check digit
        "11222333000118",  # swapped check digits
        "12ABC34501DE36",  # wrong second check digit, alphanumeric
        "12ABC34501DE25",  # wrong first check digit, alphanumeric
        "12ABC34501DE53",  # swapped check digits, alphanumeric
        "12ABC34501DD35",  # altered base letter
        "12ABC34501DE3A",  # letter in check digit
        "12ABC34501DEA5",
        "11111111111111",
        "00000000000000",
        "AAAAAAAAAAAAAA",
        "1122233300018",  # 13 digits is zero-padded and fails the check digits
        "112223330001811",  # too long
        "12ABC34501DE351",
        "12ABC34501D35",  # alphanumeric with fewer than 14 characters
        "",
        "...-/",
        "   ",
        0,
        None,
        True,
        False,
    ],
)
def test_invalid_cnpj(cnpj):
    assert is_valid_cnpj(cnpj) is False


def test_public_export_is_the_validator():
    assert preprocessing.is_valid_cnpj is is_valid_cnpj
