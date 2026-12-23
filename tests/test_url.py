"""Tests that Redis URLs are validated and logged without exposing credentials."""

import logging
import traceback
from unittest.mock import Mock, patch

import pytest
from celery.utils.collections import LimitedSet  # type: ignore[attr-defined]
from fakeredis import FakeRedis

from celery_redis_statedb.bootstep import RedisStatePersistence
from celery_redis_statedb.url import INVALID_URL, describe_redis_url, validate_redis_url

# "S3C" and "RET" are looked for separately, because parse errors quote only a part
MALFORMED_URLS = [
    "redis://user:S3C/RET@localhost:6379/0",
    "redis://user:S3C#RET@localhost:6379/0",
    "redis://user:S3C?RET@localhost:6379/0",
    "redis://user:S3C[RET@localhost:6379/0",
    "redis://user:S3C\u2100RET@localhost:6379/0",
    "redis://user:S3CRET@localhost:port/0",
    # These parse, with "user" as the host and part of the password as the port
    "redis://user:12/S3CRET@localhost:6379/0",
    "redis://user:12#S3CRET@localhost:6379/0",
    "redis://user:12?S3CRET@localhost:6379/0?ssl_cert_reqs=required",
    "redis://user:12?S3C=RET@localhost:6379/0",
    "redis://user:12/a?S3C=RET@localhost:6379/0",
    # Here part of the password is the host
    "redis://user:x@S3C?k=RET@localhost:6379/0",
    # Not ambiguous for redis-py, but it cannot be told apart from the ones above
    "redis://localhost:6379/0?password=S3C@RET",
]


def make_worker() -> Mock:
    worker = Mock()
    worker.hostname = "test-worker@hostname"
    worker.state.revoked = LimitedSet(maxlen=100)
    worker.app.clock.adjust = Mock(return_value=100)
    worker.app.conf.redis_state_key_prefix = "celery:worker:state:"
    worker._redis_persistence = None
    return worker


def assert_no_secret(text: str) -> None:
    # Ignore case, because urlsplit lowercases the host
    assert "s3c" not in text.lower()
    assert "ret" not in text.lower().replace("retr", "")


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("redis://localhost:6379/0", "redis://localhost:6379/0"),
        ("redis://localhost", "redis://localhost:6379/0"),
        ("redis://", "redis://localhost:6379/0"),
        ("redis://[::1]:6380/1", "redis://[::1]:6380/1"),
        ("redis://localhost:6379/1?db=3", "redis://localhost:6379/3"),
        ("rediss://user:S3CRET@host:6379/2?ssl_cert_reqs=required", "rediss://host:6379/2"),
        ("redis://:S3C%2FRET@host:6379/2", "redis://host:6379/2"),
        ("redis://user:S3C@RET@host:6379/2", "redis://host:6379/2"),
        ("redis://host:6379/2?password=S3C%40RET", "redis://host:6379/2"),
        ("redis://host:6379/S3CRET", INVALID_URL),
    ],
)
def test_describe_redis_url(url: str, expected: str) -> None:
    validate_redis_url(url)
    assert describe_redis_url(url) == expected


@pytest.mark.parametrize("url", MALFORMED_URLS)
def test_malformed_url_is_rejected_without_secret(
    url: str, caplog: pytest.LogCaptureFixture
) -> None:
    """Uses the real redis.from_url: no connection is made for these URLs."""
    caplog.set_level(logging.DEBUG)
    worker = make_worker()

    with pytest.raises(ValueError, match="percent-encode") as excinfo:
        RedisStatePersistence(worker, redis_statedb=url).create(worker)

    assert describe_redis_url(url) == INVALID_URL
    assert INVALID_URL in caplog.text
    assert_no_secret(caplog.text)
    # Without source lines, which could contain the test's own URLs
    assert_no_secret("".join(traceback.format_exception_only(excinfo.value)))
    assert excinfo.value.__suppress_context__


def test_valid_url_is_logged_without_credentials(
    fake_redis: FakeRedis, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    worker = make_worker()
    url = "rediss://S3Cuser:S3CRET@host:6379/2?ssl_cert_reqs=required"

    with patch("celery_redis_statedb.state.redis.from_url", return_value=fake_redis) as from_url:
        with patch("celery_redis_statedb.bootstep.atexit.register"):
            RedisStatePersistence(worker, redis_statedb=url).create(worker)

    assert from_url.call_args[0][0] == url
    assert caplog.text.count("rediss://host:6379/2") == 2
    assert_no_secret(caplog.text)


def test_warns_when_url_has_wrong_scheme(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)

    assert not RedisStatePersistence(Mock(), redis_statedb="user:S3CRET@host:6379/0").enabled

    assert [record.levelname for record in caplog.records] == ["WARNING"]
    assert_no_secret(caplog.text)


@pytest.mark.parametrize("url", [None, ""])
def test_info_when_url_is_missing(url: str | None, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)

    assert not RedisStatePersistence(Mock(), redis_statedb=url).enabled

    assert [record.levelname for record in caplog.records] == ["INFO"]
