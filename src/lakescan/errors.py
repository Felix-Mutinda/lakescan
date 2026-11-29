"""Errors that lakescan raises."""


class LakescanError(Exception):
    """Base class for lakescan's own errors.

    Catching it handles the failures that lakescan itself reports. Errors from
    the operating system or other libraries aren't converted automatically.
    """


class InvalidRequestError(LakescanError):
    """The request is malformed, whatever data it's run against."""


class SchemaError(LakescanError):
    """The request doesn't fit the schema of the data."""
