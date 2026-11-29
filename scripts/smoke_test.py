"""Check an installed copy of lakescan, as a user would get it.

Run it in an environment that has only the built package installed. CI runs it
against the wheel, and releases will run it against the published package.
"""

import sys
from importlib.resources import files
from pathlib import Path

import lakescan

SOURCE_DIR = Path(__file__).resolve().parents[1] / "src"


def main() -> None:
    location = Path(lakescan.__file__).resolve()

    if location.is_relative_to(SOURCE_DIR):
        sys.exit(f"FAIL: imported the source tree, not an installed package: {location}")
    if not files("lakescan").joinpath("py.typed").is_file():
        sys.exit("FAIL: py.typed is missing from the installed package")

    print(f"OK: lakescan {lakescan.__version__} from {location}")


if __name__ == "__main__":
    main()
