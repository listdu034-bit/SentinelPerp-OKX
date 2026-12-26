"""Pure wick-detection helpers following Tokyo Rule 5 (WICK_BODY_RATIO = 1.05).

Frozen contract shared with okx_review.py:
  - WICK_BODY_RATIO = 1.05
  - is_lower_wick(o, lo, c)
  - is_upper_wick(o, hi, c)
  - eff_low(o, lo, c)
  - eff_high(o, hi, c)

When ``open`` is None/missing on an edge bar, helpers fall back to ``close`` so
wick checks never crash or false-fire.
"""

from collections.abc import Mapping
from math import isfinite
from typing import Any

WICK_BODY_RATIO = 1.05


def _valid_price(value: Any) -> bool:
    return value is not None and value > 0 and isfinite(value)


def is_lower_wick(o: float | None, lo: float | None, c: float | None) -> bool:
    """True when an hourly bar's body low exceeds lo * 1.05 (lower wick)."""
    o_val = o if _valid_price(o) else c
    if not (_valid_price(o_val) and _valid_price(lo) and _valid_price(c)):
        return False
    return min(o_val, c) > lo * WICK_BODY_RATIO


def is_upper_wick(o: float | None, hi: float | None, c: float | None) -> bool:
    """True when an hourly bar's high exceeds body high * 1.05 (upper wick)."""
    o_val = o if _valid_price(o) else c
    if not (_valid_price(o_val) and _valid_price(hi) and _valid_price(c)):
        return False
    return hi > max(o_val, c) * WICK_BODY_RATIO


def eff_low(o: float | None, lo: float | None, c: float | None) -> float:
    """Effective low: body min(open, close) on a lower wick, otherwise lo."""
    o_val = o if _valid_price(o) else c
    if is_lower_wick(o_val, lo, c):
        return min(o_val, c)
    return lo


def eff_high(o: float | None, hi: float | None, c: float | None) -> float:
    """Effective high: body max(open, close) on an upper wick, otherwise hi."""
    o_val = o if _valid_price(o) else c
    if is_upper_wick(o_val, hi, c):
        return max(o_val, c)
    return hi


def _row_open_close(row: Mapping[str, Any]) -> tuple[float | None, float | None]:
    c = row["close"] if "close" in row else None
    c_val = c if _valid_price(c) else None
    o = row["open"] if "open" in row else None
    o_val = o if _valid_price(o) else c_val
    return o_val, c_val


def row_is_lower_wick(row: Mapping[str, Any]) -> bool:
    """Mapping helper for ``is_lower_wick``; falls back to close when open is absent."""
    lo = row["low"] if "low" in row else None
    o, c = _row_open_close(row)
    return is_lower_wick(o, lo, c)


def row_is_upper_wick(row: Mapping[str, Any]) -> bool:
    """Mapping helper for ``is_upper_wick``; falls back to close when open is absent."""
    hi = row["high"] if "high" in row else None
    o, c = _row_open_close(row)
    return is_upper_wick(o, hi, c)


def row_eff_low(row: Mapping[str, Any]) -> float | None:
    """Mapping helper for ``eff_low``; falls back to close when low is invalid."""
    lo = row["low"] if "low" in row else None
    o, c = _row_open_close(row)
    if _valid_price(lo):
        return eff_low(o, lo, c) if (_valid_price(o) and _valid_price(c)) else lo
    return c


def row_eff_high(row: Mapping[str, Any]) -> float | None:
    """Mapping helper for ``eff_high``; returns None when high is invalid."""
    hi = row["high"] if "high" in row else None
    if not _valid_price(hi):
        return None
    o, c = _row_open_close(row)
    return eff_high(o, hi, c) if (_valid_price(o) and _valid_price(c)) else hi
