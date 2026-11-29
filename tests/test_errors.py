"""The error hierarchy that callers rely on."""

import lakescan
from lakescan.errors import LakescanError


def test_base_error_is_public() -> None:
    assert lakescan.LakescanError is LakescanError
    assert "LakescanError" in lakescan.__all__


def test_base_error_is_an_ordinary_exception() -> None:
    assert issubclass(LakescanError, Exception)
