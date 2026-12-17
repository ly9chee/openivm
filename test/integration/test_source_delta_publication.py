#!/usr/bin/env python3
"""Run namespace lifecycle checks with an isolated database for real reopen coverage.

The prepared snapshot-expiry case needs the DuckLake extension of this build, which builds without vcpkg (and
clang-tidy builds) do not produce. It is passed when the build's repository holds it, and skipped otherwise.
"""

import subprocess
import sys
import tempfile
from pathlib import Path

binary = Path(sys.argv[1]).resolve()
# build/<type>/extension/openivm/<binary> -> build/<type>/repository
repository = binary.parents[2] / "repository"
arguments = []
if list(repository.glob("*/*/ducklake.duckdb_extension")):
    arguments.append(str(repository))
else:
    print(f"SKIP: no DuckLake extension under {repository}; the prepared snapshot-expiry case is not run")

with tempfile.TemporaryDirectory(prefix="openivm-lifecycle-") as directory:
    subprocess.run(
        [str(binary), str(Path(directory) / "namespace.db"), *arguments],
        check=True,
    )
