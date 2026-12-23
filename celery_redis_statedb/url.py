"""Validate Redis URLs and describe them in logs without exposing credentials."""

from urllib.parse import SplitResult, parse_qs, urlsplit

INVALID_URL = "<invalid Redis URL>"


def _split(url: str) -> SplitResult:
    """Split a Redis URL, raising ValueError if it is malformed.

    The error can quote parts of the URL, so callers must not log or chain it.
    """
    parts = urlsplit(url)
    parts.port  # raises ValueError when the port is not valid
    # An unescaped "/", "?" or "#" in the password ends the host part early, which leaves
    # the "@" behind. Passing such a URL on would use pieces of the password as host or port.
    if "@" in parts.path or "@" in parts.fragment or "@" in parts.query:
        raise ValueError("misplaced '@'")
    return parts


def validate_redis_url(url: str) -> None:
    """Raise a ValueError that does not quote the URL if it is malformed."""
    try:
        _split(url)
    except ValueError:
        raise ValueError(
            "Malformed Redis URL (value hidden because it may contain a password). Check the "
            "host and port, and percent-encode special characters in the username and password."
        ) from None


def describe_redis_url(url: str) -> str:
    """Return the scheme, host, port and db of a Redis URL. Never raises.

    Built only from those parts, because the query string can hold a password too.
    """
    try:
        parts = _split(url)
        # redis-py prefers ?db= over the path
        db = int(parse_qs(parts.query).get("db", [parts.path.strip("/") or "0"])[0])
    except ValueError:
        return INVALID_URL
    host = parts.hostname or "localhost"
    if ":" in host:
        host = f"[{host}]"
    return f"{parts.scheme}://{host}:{parts.port or 6379}/{db}"
