import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from domain import (DEFAULT_RETRY_DELAYS, host_blocked, is_retryable_status,
                    is_success, jittered, retry_delay, sign, verify)


def test_schedule_matches_spec():
    assert DEFAULT_RETRY_DELAYS == [5, 300, 1800, 7200, 18000, 36000]
    for n in range(1, 7):
        assert retry_delay(DEFAULT_RETRY_DELAYS, n) is not None
    assert retry_delay(DEFAULT_RETRY_DELAYS, 7) is None


def test_jitter_stays_in_bounds():
    assert jittered(100, 1.0) == 100
    assert jittered(100, 0.8) == 80
    assert jittered(100, 1.2) == 120
    assert jittered(100, 0.0) == 80  # clamped
    assert jittered(100, 99.0) == 120  # clamped


def test_classification():
    for c in (200, 204, 299):
        assert is_success(c)
    for c in (408, 429, 500, 503):
        assert is_retryable_status(c)
    for c in (200, 301, 400, 401, 404, 422):
        assert not is_retryable_status(c)


def test_hmac_vector():
    # Same independently computed vector as Rust/Go implementations.
    body = b'{"a":1}'
    sig = sign("secret", "1700000000", body)
    assert sig == "49f24e537407743fa4a0242bb63b94b9a47ee99cbbe071ccd8a22550ae411686"
    assert verify("secret", "1700000000", body, sig)
    assert not verify("wrong", "1700000000", body, sig)
    assert not verify("secret", "1700000001", body, sig)


def test_blocked_hosts():
    for h in ("127.0.0.1", "10.0.0.5", "172.16.0.1", "192.168.1.1",
              "169.254.169.254", "0.0.0.0", "localhost", "api.localhost",
              "service.internal", "::1", "fe80::1", "fd00::1",
              "::ffff:10.0.0.1"):
        assert host_blocked(h), h
    for h in ("example.com", "hooks.example.com", "93.184.216.34"):
        assert not host_blocked(h), h
