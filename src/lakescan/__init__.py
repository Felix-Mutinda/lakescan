"""lakescan: scan lakehouse file and table formats into Arrow."""

from importlib.metadata import version

from lakescan.errors import LakescanError

__all__ = ["LakescanError", "__version__"]

__version__ = version("lakescan")
