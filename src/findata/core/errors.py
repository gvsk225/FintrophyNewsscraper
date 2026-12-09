"""Standardized exceptions for findata jobs."""


class FindataError(Exception):
    """Base exception for all findata operations."""
    pass


class DataNotYetAvailable(FindataError):
    """Raised when source data for a given date is not yet published."""
    pass


class RetryableError(FindataError):
    """Raised for transient issues like rate limits, network timeouts, 502/503/504."""
    pass


class NonRetryableError(FindataError):
    """Raised for schema mismatches, corrupt data, unrecoverable failures."""
    pass


class SkipRun(FindataError):
    """An intentional skip, such as an existing partition."""


class DataQualityError(NonRetryableError):
    """Invalid input data."""


class FatalError(NonRetryableError):
    """An unrecoverable job error."""
