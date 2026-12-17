"""Exception hierarchy. The worker decides retry-vs-DLQ purely from these types."""
from __future__ import annotations


class SignatureError(Exception):
    """Webhook signature missing, malformed, stale or wrong."""


class PayloadError(ValueError):
    """Webhook body could not be parsed / failed validation."""


class VendorError(Exception):
    """Base class for failures talking to an upstream vendor."""


class PermanentError(VendorError):
    """Retrying cannot help (bad credentials, 4xx, unknown tenant...). -> DLQ immediately."""


class NotFoundError(PermanentError):
    """Upstream says the resource does not exist (recorded as found=False, not a failure)."""


class RetryableError(VendorError):
    """Transient failure. Retried with exponential backoff, then DLQ."""

    def __init__(self, message: str, retry_after: float | None = None):
        super().__init__(message)
        self.retry_after = retry_after


class RateLimited(RetryableError):
    """Vendor quota hit (HTTP 429) or local token bucket would block too long."""


class UpstreamError(RetryableError):
    """5xx / network error / timeout from the vendor."""


class LockBusy(RetryableError):
    """Another worker is processing the same order right now."""
