"""Unit tests: value normalization and validators."""

import pytest

from dq_platform.normalization import (
    has_whitespace_issue,
    is_valid_date,
    is_valid_email,
    is_valid_phone,
    normalize_email,
    normalize_name,
    normalize_phone,
    normalize_text,
    parse_number,
)


@pytest.mark.parametrize("raw,expected", [
    ("  Alice@Example.COM ", "alice@example.com"),
    (None, None),
    ("", None),
    ("   ", None),
])
def test_normalize_email(raw, expected):
    assert normalize_email(raw) == expected


@pytest.mark.parametrize("email,valid", [
    ("a@example.com", True),
    ("first.last+tag@sub.example.co.in", True),
    ("not-an-email", False),
    ("missing@domain", False),
    ("bad@@example.com", False),
    ("", False),
    (None, False),
])
def test_is_valid_email(email, valid):
    assert is_valid_email(email) is valid


@pytest.mark.parametrize("raw,expected", [
    ("+91 98765-43210", "919876543210"),
    ("(91) 98765 43210", "919876543210"),
    ("0091 98765 43210", "919876543210"),
    ("abc-phone", None),
    (None, None),
])
def test_normalize_phone(raw, expected):
    assert normalize_phone(raw) == expected


@pytest.mark.parametrize("phone,valid", [
    ("9876543210", True),
    ("+91 98765 43210", True),
    ("12345", False),
    ("abc", False),
    ("", False),
])
def test_is_valid_phone(phone, valid):
    assert is_valid_phone(phone) is valid


def test_name_and_text_normalization():
    assert normalize_name("  John   DOE ") == "john doe"
    assert normalize_text("  New   York ") == "New York"
    assert normalize_text("") is None


def test_whitespace_detection():
    assert has_whitespace_issue(" a") is True
    assert has_whitespace_issue("a  b") is True
    assert has_whitespace_issue("ok") is False
    assert has_whitespace_issue(None) is False


@pytest.mark.parametrize("raw,expected", [("12.5", 12.5), ("-3", -3.0), ("", None), ("abc", None), (None, None)])
def test_parse_number(raw, expected):
    assert parse_number(raw) == expected


@pytest.mark.parametrize("raw,valid", [
    ("2025-01-01", True),
    ("2025-01-01 10:00:00", True),
    ("not-a-date", False),
    ("", False),
    (None, False),
])
def test_is_valid_date(raw, valid):
    assert is_valid_date(raw) is valid
