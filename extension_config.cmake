# This file is included by DuckDB's build system to discover the keboola extension.

# The extension version is read from description.yml, the single place a release
# bumps it. The build passes it on as EXT_VERSION_KEBOOLA (keboola_version()).
file(STRINGS ${CMAKE_CURRENT_LIST_DIR}/description.yml KEBOOLA_VERSION_LINE
     REGEX "^  version: \"[0-9]+\\.[0-9]+\\.[0-9]+\"$")
string(REGEX REPLACE "^  version: \"([0-9.]+)\"$" "\\1" KEBOOLA_EXTENSION_VERSION "${KEBOOLA_VERSION_LINE}")
if(NOT KEBOOLA_EXTENSION_VERSION MATCHES "^[0-9]+\\.[0-9]+\\.[0-9]+$")
    message(FATAL_ERROR "description.yml has no extension version line of the form '  version: \"X.Y.Z\"'")
endif()

duckdb_extension_load(keboola
    SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}
    EXTENSION_VERSION ${KEBOOLA_EXTENSION_VERSION}
    LOAD_TESTS
)
