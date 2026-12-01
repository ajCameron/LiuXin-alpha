"""Import adapter sources for unit tests; installation is checked separately."""

import sys
from pathlib import Path

for package in (
    "calibre",
    "google_books",
    "internet_archive",
    "openlibrary",
    "wikidata",
    "gutenberg",
):
    sys.path.insert(
        0, str(Path(__file__).parents[2] / "external_plugins" / package / "src")
    )
