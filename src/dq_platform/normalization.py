"""Value normalization shared by data quality and identity resolution."""

from __future__ import annotations

import re

EMAIL_RE = re.compile(r"^[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+$")
PHONE_RE = re.compile(r"^\+?[0-9]{10,15}$")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}")


def normalize_email(value: object) -> str | None:
    if value is None:
        return None
    text = str(value).strip().lower()
    return text or None


def is_valid_email(value: object) -> bool:
    text = normalize_email(value)
    return bool(text and EMAIL_RE.match(text))


def normalize_phone(value: object) -> str | None:
    """Keep digits only, drop a leading 00 international prefix."""
    if value is None:
        return None
    digits = re.sub(r"\D", "", str(value))
    if digits.startswith("00"):
        digits = digits[2:]
    return digits or None


def is_valid_phone(value: object) -> bool:
    digits = normalize_phone(value)
    return bool(digits and PHONE_RE.match("+" + digits if len(digits) > 10 else digits))


def normalize_name(value: object) -> str | None:
    if value is None:
        return None
    text = " ".join(str(value).split()).strip().lower()
    return text or None


def normalize_text(value: object) -> str | None:
    if value is None:
        return None
    text = " ".join(str(value).split()).strip()
    return text or None


def has_whitespace_issue(value: object) -> bool:
    if value is None:
        return False
    text = str(value)
    return text != text.strip() or "  " in text


def parse_number(value: object) -> float | None:
    if value is None or str(value).strip() == "":
        return None
    try:
        return float(str(value).strip())
    except (TypeError, ValueError):
        return None


def is_valid_date(value: object) -> bool:
    if value is None:
        return False
    text = str(value).strip()
    if not _DATE_RE.match(text):
        return False
    try:
        import datetime as _dt

        _dt.datetime.fromisoformat(text.replace("Z", "+00:00"))
        return True
    except ValueError:
        return False
