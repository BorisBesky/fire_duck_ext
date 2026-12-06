PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

# Configuration of extension
EXT_NAME=fire_duck_ext
EXT_CONFIG=${PROJ_DIR}extension_config.cmake

# extension-ci-tools exports DUCKDB_VERSION from the `duckdb_version` workflow
# input, which is the git ref to check out. For release tags (v2.0.0, v1.5.6)
# that is also the product version cmake should stamp. For the informational
# DuckDB `main` build, the ref is the branch name "main". CMake then stamps
# the engine and every extension footer with "main", but at load time
# GetVersionDirectoryName() treats "main" as a release (it only excludes
# "-dev" versions) and prefixes it via NormalizeVersionTag() to "vmain".
# The test runner then fails with:
#   built for DuckDB version 'main' ... this version of DuckDB is 'vmain'
# Drop the branch name so cmake computes vX.Y.0-devN instead, which
# normalizes to the git hash on both sides. This works around
# duckdb/extension-ci-tools leaving a branch ref in DUCKDB_VERSION.
ifeq ($(DUCKDB_VERSION),main)
  unexport DUCKDB_VERSION
endif

# Include the Makefile from extension-ci-tools
include extension-ci-tools/makefiles/duckdb_extension.Makefile
