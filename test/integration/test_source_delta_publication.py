#!/usr/bin/env python3
"""Run namespace lifecycle checks with an isolated database for real reopen coverage.

Usage: test_source_delta_publication.py <source_delta_publication_test> [<extension repository>]

The prepared snapshot-expiry case installs the DuckLake extension of this build from its local extension
repository: the given one (a build configured with LOCAL_EXTENSION_REPO), or <build root>/repository. A build
that compiles DuckLake must have put it there. Builds without DuckLake (no vcpkg, clang-tidy) skip the case.
"""

import subprocess
import sys
import tempfile
from pathlib import Path

binary = Path(sys.argv[1]).resolve()
# The build root holds CMakeCache.txt: build/<type> above extension/openivm/<binary>, with a configuration
# directory such as Release/ in between for multi-config generators.
build_directory = next((parent for parent in binary.parents if (parent / "CMakeCache.txt").is_file()), None)
if build_directory is None:
    raise SystemExit(f"No CMake build directory contains {binary}")
repository = Path(sys.argv[2]).resolve() if len(sys.argv) > 2 else build_directory / "repository"
arguments = []
if list(repository.glob("*/*/ducklake.duckdb_extension")):
    arguments.append(str(repository))
elif (build_directory / "extension" / "ducklake").is_dir():
    raise SystemExit(f"This build compiles DuckLake, but {repository} holds no DuckLake extension")
else:
    print("SKIP: this build has no DuckLake extension; the prepared snapshot-expiry case is not run")

with tempfile.TemporaryDirectory(prefix="openivm-lifecycle-") as directory:
    subprocess.run(
        [str(binary), str(Path(directory) / "namespace.db"), *arguments],
        check=True,
    )
