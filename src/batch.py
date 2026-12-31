"""Shared by the local CLI and the Lambda package."""
from datetime import date
import re

VERSION = "2"


def batch_month(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}", value):
        raise ValueError("Expected YYYY-MM")
    date.fromisoformat(value + "-01")
    return value
