import os
from pathlib import Path
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.io.pyarrow import PyArrowFileIO

if os.name == "nt":
    parse_uri = PyArrowFileIO.parse_location

    def windows_location(location, properties=None):
        scheme, host, path = parse_uri(location, properties or {})
        if scheme == "file" and path.startswith("/") and path[2:3] == ":":
            path = path[1:]
        return scheme, host, path

    PyArrowFileIO.parse_location = staticmethod(windows_location)

home = Path(os.environ.get("HW6_HOME", "D:/HW6-Iceberg")).resolve()
warehouse = home / "lake"
warehouse.mkdir(exist_ok=True, parents=True)
catalog = SqlCatalog("jobs", uri="sqlite:///" + (home / "catalog.db").as_posix(),
                     warehouse=warehouse.as_uri())
