"""Check a completed online backup's checksums, SQLite integrity and PG archive."""
import argparse
import gzip
import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    directory = args.directory.resolve()
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["completed"]
    for name, expected in manifest["sha256"].items():
        path = (directory / name).resolve()
        assert path.parent == directory, "Invalid manifest path"
        with path.open("rb") as stream:
            assert hashlib.file_digest(stream, "sha256").hexdigest() == expected, "Backup checksum mismatch"
    if manifest["mode"] == "online":
        for name in ("telecom-airflow.db", "telecom-superset.db"):
            with sqlite3.connect((directory / name).as_uri() + "?mode=ro", uri=True) as database:
                assert database.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        with (directory / "telecom_analytics.dump").open("rb") as stream:
            subprocess.run(["docker", "exec", "-i", "telecom-postgres", "pg_restore", "--list"],
                           stdin=stream, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, check=True)
        print("PASS: SHA-256, both SQLite integrity checks and PostgreSQL archive catalog")
    else:
        import tarfile
        for name in manifest["sha256"]:
            if name.endswith(".tar.gz"):
                with tarfile.open(directory / name) as archive:
                    assert archive.getmembers(), "Empty volume archive"
                # Reading only the tar catalog does not check the gzip trailer.
                with gzip.open(directory / name, "rb") as stream:
                    while stream.read(1024 * 1024):
                        pass
        print("PASS: SHA-256, volume archive catalogs and full gzip CRC (restore rehearsal still required)")


if __name__ == "__main__":
    main()
