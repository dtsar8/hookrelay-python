"""Pure domain logic: delivery state machine, retry policy, response
classification, HMAC signing, SSRF validation. No DB/HTTP I/O here
(except DNS resolution in validate_url), so everything is unit-testable.

[SDLC: Design] Same decisions as the Rust reference implementation:
6-interval schedule = 7 attempts total; permanent 4xx -> DLQ.
"""
import hashlib
import hmac
import ipaddress
import random
import secrets
import socket
from urllib.parse import urlparse

STATUS_PENDING = "pending"
STATUS_IN_FLIGHT = "in_flight"
STATUS_RETRY_SCHEDULED = "retry_scheduled"
STATUS_DELIVERED = "delivered"
STATUS_DLQ = "dlq"
STATUS_CANCELLED = "cancelled"

OUTCOME_SUCCESS = "success"
OUTCOME_FAILED = "failed"

# Backoff between attempts: 5s -> 5m -> 30m -> 2h -> 5h -> 10h.
DEFAULT_RETRY_DELAYS = [5, 300, 1800, 7200, 18000, 36000]


def retry_delay(schedule, attempt_number):
    """Delay (seconds) before the next try after 1-based attempt failed, or None."""
    idx = attempt_number - 1
    if 0 <= idx < len(schedule):
        return schedule[idx]
    return None


def jittered(delay, factor):
    """Apply jitter clamped to [0.8, 1.2] (thundering-herd guard)."""
    factor = max(0.8, min(1.2, factor))
    return delay * factor


def random_jitter_factor():
    return random.uniform(0.8, 1.2)


def is_success(code):
    return 200 <= code < 300


def is_retryable_status(code):
    return code in (408, 429) or 500 <= code < 600


def is_terminal(status):
    return status in (STATUS_DELIVERED, STATUS_DLQ, STATUS_CANCELLED)


def sign(secret, timestamp, body: bytes) -> str:
    """Hex HMAC-SHA256(secret, "{timestamp}.{body}") — Svix-style."""
    mac = hmac.new(secret.encode(), msg=f"{timestamp}.".encode() + body,
                   digestmod=hashlib.sha256)
    return mac.hexdigest()


def verify(secret, timestamp, body: bytes, signature_hex: str) -> bool:
    return hmac.compare_digest(sign(secret, timestamp, body), signature_hex)


def generate_secret() -> str:
    return secrets.token_hex(32)


def _ip_blocked(ip) -> bool:
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        return _ip_blocked(ip.ipv4_mapped)
    return (ip.is_loopback or ip.is_private or ip.is_link_local
            or ip.is_multicast or ip.is_unspecified)


def host_blocked(host: str) -> bool:
    """Synchronous check: localhost names + literal IPs."""
    h = host.rstrip(".").lower()
    if h == "localhost" or h.endswith((".localhost", ".local", ".internal")):
        return True
    try:
        return _ip_blocked(ipaddress.ip_address(h))
    except ValueError:
        return False


def validate_url(raw: str, allow_private: bool):
    """Parse + SSRF-check an endpoint URL. Raises ValueError with a message.
    [SDLC: Verification] Known residual risk: DNS-rebinding TOCTOU between
    this check and the HTTP client's own resolution."""
    parsed = urlparse(raw)
    if parsed.scheme not in ("http", "https"):
        raise ValueError(f"unsupported scheme {parsed.scheme!r} (http/https only)")
    if parsed.username or parsed.password:
        raise ValueError("credentials in URL are not allowed")
    host = parsed.hostname
    if not host:
        raise ValueError("URL has no host")
    if allow_private:
        return parsed
    if host_blocked(host):
        raise ValueError(
            f"host {host!r} is not a public address (SSRF protection; "
            "set ALLOW_PRIVATE_ENDPOINTS=1 for local dev)")
    try:
        ipaddress.ip_address(host)
        return parsed  # literal public IP (blocked case handled above)
    except ValueError:
        pass
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    try:
        infos = socket.getaddrinfo(host, port, proto=socket.IPPROTO_TCP)
    except socket.gaierror as e:
        raise ValueError(f"cannot resolve host {host!r}: {e}") from e
    for info in infos:
        ip = ipaddress.ip_address(info[4][0])
        if _ip_blocked(ip):
            raise ValueError(
                f"host {host!r} resolves to a non-public address {ip} (SSRF protection)")
    return parsed
