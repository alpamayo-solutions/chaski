"""Canonical record bytes of the shared core (format ``feed/1``): RFC 8785.

A record is the same bytes in a read route and in the stream (shared core,
``shared/feed/README.md`` §2). Its canonical form is RFC 8785 (JCS) without
exceptions: object keys sorted by UTF-16 code units at every level, no white
space, strings escaped only as RFC 8785 §3.2.2.2, numbers as ECMAScript
``Number::toString`` of the IEEE 754 double, UTF-8. A value without such a
form (NaN, infinity, an integer that is no double exactly, a lone surrogate)
raises :class:`ValueError`; a value that must stay exact there travels as a
string.

Standard library only.
"""

from __future__ import annotations

import decimal
from typing import Any

MAX_SAFE_INT = 2**53 - 1

_ESCAPES = {'"': '\\"', "\\": "\\\\", "\b": "\\b", "\t": "\\t", "\n": "\\n", "\f": "\\f", "\r": "\\r"}


def _string(s: str) -> str:
    out = []
    for ch in s:
        if ch in _ESCAPES:
            out.append(_ESCAPES[ch])
        elif ord(ch) < 0x20:
            out.append(f"\\u{ord(ch):04x}")
        elif 0xD800 <= ord(ch) <= 0xDFFF:
            raise ValueError("a lone surrogate has no canonical form")
        else:
            out.append(ch)
    return '"' + "".join(out) + '"'


def _number(x: int | float) -> str:
    if isinstance(x, int):
        if abs(x) <= MAX_SAFE_INT:
            return str(x)
        try:
            f = float(x)
        except OverflowError:
            raise ValueError(f"integer {x} is no double") from None
        if int(f) != x:
            raise ValueError(f"integer {x} is no double exactly")
        x = f
    if x != x or x in (float("inf"), float("-inf")):
        raise ValueError("NaN or infinity has no canonical form")
    if x == 0:
        return "0"
    sign = "-" if x < 0 else ""
    d = decimal.Decimal(repr(abs(x))).normalize()
    _, digits, exp = d.as_tuple()
    assert isinstance(exp, int)  # noqa: S101 - a finite Decimal
    s = "".join(map(str, digits)).rstrip("0") or "0"
    exp += len(digits) - len(s)
    k, n = len(s), len(s) + exp
    if k <= n <= 21:
        body = s + "0" * (n - k)
    elif 0 < n <= 21:
        body = s[:n] + "." + s[n:]
    elif -6 < n <= 0:
        body = "0." + "0" * (-n) + s
    else:
        e = n - 1
        body = s[0] + ("." + s[1:] if k > 1 else "") + "e" + ("+" if e > 0 else "-") + str(abs(e))
    return sign + body


def _utf16(key: str) -> bytes:
    return key.encode("utf-16-be", "surrogatepass")


def _jcs(o: Any) -> str:
    if o is None:
        return "null"
    if o is True:
        return "true"
    if o is False:
        return "false"
    if isinstance(o, (int, float)):
        return _number(o)
    if isinstance(o, str):
        return _string(o)
    if isinstance(o, (list, tuple)):
        return "[" + ",".join(_jcs(x) for x in o) + "]"
    if isinstance(o, dict):
        for k in o:
            if not isinstance(k, str):
                raise ValueError("an object key must be a string")
        return "{" + ",".join(_string(k) + ":" + _jcs(o[k]) for k in sorted(o, key=_utf16)) + "}"
    raise ValueError(f"{type(o).__name__} has no canonical form")


def canonical(value: Any) -> bytes:
    """The canonical bytes of ``value`` (RFC 8785); :class:`ValueError` for
    a value that has none."""
    return _jcs(value).encode("utf-8")
