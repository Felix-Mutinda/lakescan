"""Errors that lakescan raises."""


class LakescanError(Exception):
    """Base class for lakescan's own errors.

    Catching it handles the failures that lakescan itself reports. Errors from
    the operating system or other libraries aren't converted automatically.
    """
