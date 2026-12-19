"""Parse application logs and count activity per level and per user email.

Bug: EMAIL_RE nests quantifiers, ([a-zA-Z0-9_]+\\.?)+ . A long token with no
"@" makes the regex engine backtrack exponentially (ReDoS), so the worker hangs
with no exception and no traceback.
"""
import re
from collections import Counter

LINE_RE = re.compile(rb"^(?P<ts>\S+)\s+(?P<level>[A-Z]+)\s+(?P<rest>.*)$")
EMAIL_RE = re.compile(rb"(?P<email>([a-zA-Z0-9_]+\.?)+@[a-zA-Z0-9]+\.[a-z]{2,})")

REFINE_UNITS = True


def run(payload: bytes) -> dict:
    levels = Counter()
    users = Counter()
    malformed = 0
    for line in payload.splitlines():
        m = LINE_RE.match(line)
        if not m:
            malformed += 1
            continue
        levels[m["level"].decode()] += 1
        for em in EMAIL_RE.finditer(m["rest"]):
            users[em["email"].decode()] += 1
    return {
        "lines": sum(levels.values()) + malformed,
        "malformed": malformed,
        "levels": dict(levels),
        "top_users": users.most_common(5),
    }


def split(payload: bytes) -> list[bytes]:
    return payload.splitlines(keepends=True)


def join(units: list[bytes]) -> bytes:
    return b"".join(units)
