from pathlib import Path
from urllib.parse import unquote, urlsplit

from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.io.pyarrow import PyArrowFileIO


class ArchiveFileIO(PyArrowFileIO):
    """Read old absolute paths from an extracted HW6 archive."""

    def new_input(self, location):
        uri = urlsplit(location)
        path = Path(unquote(uri.path))
        original = Path(self.properties["archive.original_root"])
        local = Path(self.properties["archive.local_root"])
        if uri.scheme in ("", "file") and path.is_relative_to(original):
            return super().new_input(str(local / path.relative_to(original)))
        return super().new_input(location)


def open_catalog(root):
    root = root.resolve()
    database = root / "catalog.sqlite"
    if not database.is_file():
        raise FileNotFoundError(database)
    properties = {"warehouse": (root / "warehouse").as_uri()}
    origin_file = root / "original_root.txt"
    if origin_file.is_file():
        properties.update({
            "py-io-impl": "catalog.ArchiveFileIO",
            "archive.original_root": origin_file.read_text().strip(),
            "archive.local_root": str(root),
        })
    return SqlCatalog("lake", uri=f"sqlite:///{database}", **properties)
