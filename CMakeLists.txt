cmake_minimum_required(VERSION 3.16)
project(trino-cpp
    VERSION 0.6.3
    LANGUAGES CXX
)

# ── Locate tcmake build environment ───────────────────────────────────────────

if(NOT DEFINED TCMAKE_HOME)
    if(DEFINED ENV{TCMAKE_HOME})
        set(TCMAKE_HOME "$ENV{TCMAKE_HOME}")
    else()
        get_filename_component(TCMAKE_HOME "${CMAKE_CURRENT_SOURCE_DIR}/../tcmake" ABSOLUTE)
    endif()
endif()
list(APPEND CMAKE_MODULE_PATH "${TCMAKE_HOME}/cmake")

# Optional: override C++ standard before including tcmake
set(TCMAKE_CXX_STANDARD 17)

include(tcmake)

# ── Output directories ────────────────────────────────────────────────────────

set(CMAKE_ARCHIVE_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/lib)
set(CMAKE_LIBRARY_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/lib)
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)

# ── Dependencies ──────────────────────────────────────────────────────────────

tcmake_require(LIBCURL)

# tcajson, installed under the tca prefix: <prefix>/include/tcajson, <prefix>/lib.
# Searched in order: TCMAKE_PREFIX, system paths, then a built sibling source
# checkout in the workspace (<workspace>/tcajson/{include,lib}).

set(TCAJSON_MIN_VERSION 2.8.0)   # first release with lossless JsonNumber

if(NOT DEFINED TCMAKE_PREFIX AND DEFINED ENV{TCMAKE_PREFIX})
    set(TCMAKE_PREFIX "$ENV{TCMAKE_PREFIX}")
endif()
if(DEFINED TCMAKE_PREFIX)
    get_filename_component(TCMAKE_PREFIX "${TCMAKE_PREFIX}" ABSOLUTE)
endif()

find_path(TCAJSON_INCLUDE_DIR tcajson/JSON.h
    HINTS ${TCMAKE_PREFIX}/include)
find_library(TCAJSON_LIBRARY tcajson
    HINTS ${TCMAKE_PREFIX}/lib)

if(NOT TCAJSON_INCLUDE_DIR OR NOT TCAJSON_LIBRARY)
    # Workspace fallback. The source tree keeps its headers flat in include/,
    # so expose them through a build-dir shim to keep <tcajson/JSON.h> working.
    find_path(TCAJSON_WORKSPACE_DIR include/JSON.h
        PATHS "${TCMAKE_PROJECT}/tcajson" "${CMAKE_SOURCE_DIR}/../tcajson"
        NO_DEFAULT_PATH)
    if(TCAJSON_WORKSPACE_DIR)
        find_library(TCAJSON_WORKSPACE_LIBRARY tcajson
            PATHS "${TCAJSON_WORKSPACE_DIR}/lib"
            NO_DEFAULT_PATH)
        if(NOT TCAJSON_WORKSPACE_LIBRARY)
            message(FATAL_ERROR
                "tcajson source found at ${TCAJSON_WORKSPACE_DIR} but not built; "
                "run 'make arlib' there, or install it and set TCMAKE_PREFIX.")
        endif()
        set(_tcajson_shim "${CMAKE_BINARY_DIR}/tcajson-shim")
        file(MAKE_DIRECTORY "${_tcajson_shim}")
        file(CREATE_LINK "${TCAJSON_WORKSPACE_DIR}/include" "${_tcajson_shim}/tcajson"
            SYMBOLIC COPY_ON_ERROR)
        set(TCAJSON_INCLUDE_DIR "${_tcajson_shim}")
        set(TCAJSON_LIBRARY     "${TCAJSON_WORKSPACE_LIBRARY}")
    endif()
endif()

if(NOT TCAJSON_INCLUDE_DIR OR NOT TCAJSON_LIBRARY)
    message(FATAL_ERROR
        "tcajson not found (TCMAKE_PREFIX='${TCMAKE_PREFIX}', workspace "
        "'${TCMAKE_PROJECT}'). Install tcajson >= ${TCAJSON_MIN_VERSION} to a "
        "prefix and set TCMAKE_PREFIX, or build it as a sibling checkout.")
endif()

file(STRINGS "${TCAJSON_INCLUDE_DIR}/tcajson/JSON.h" _tcajson_ver_line
    REGEX "#define[ \t]+TCAJSON_VERSION")
string(REGEX REPLACE ".*\"v?([0-9.]+)\".*" "\\1" TCAJSON_VERSION "${_tcajson_ver_line}")
if(TCAJSON_VERSION VERSION_LESS TCAJSON_MIN_VERSION)
    message(FATAL_ERROR
        "tcajson ${TCAJSON_VERSION} found in ${TCAJSON_INCLUDE_DIR}; "
        "${TCAJSON_MIN_VERSION} or newer is required.")
endif()
message(STATUS "tcajson ${TCAJSON_VERSION}: ${TCAJSON_LIBRARY}")

add_library(tcajson::tcajson STATIC IMPORTED)
set_target_properties(tcajson::tcajson PROPERTIES
    IMPORTED_LOCATION             "${TCAJSON_LIBRARY}"
    INTERFACE_INCLUDE_DIRECTORIES "${TCAJSON_INCLUDE_DIR}")

# ── Library: trinoquery ──────────────────────────────────────────────────────

tcmake_add_library(trino-query
    SOURCES         src/trino-query.cpp
                    src/trino-protocol.cpp
                    src/trino-param.cpp
                    src/trino-insert.cpp
                    src/trino-maintenance.cpp
                    src/trino-transport.cpp
    PUBLIC_INCLUDES include
    TYPE            STATIC
)

# PRIVATE: tcajson headers stay out of consumers' builds; CMake still links
# libtcajson.a after libtrino-query.a for anything that links trino-query.
target_link_libraries(trino-query PRIVATE tcajson::tcajson)

# ── Executable: trinoquery ─────────────────────────────────────────────────

# The CLI alone uses tcanetpp (StringUtils). libtcanetpp.a is a single
# relocatable object, so it brings in its own needs: OpenSSL, threads, rt, dl.
tcmake_add_executable(trinoquery
    SOURCES  src/trino-cli-main.cpp
    LIBS     trino-query
    REQUIRES TCANETPP OPENSSL PTHREADS LIBRT LIBDL
)

# ── Tests (run with `make test`) ──────────────────────────────────────────────

tcmake_add_executable(trino-protocol-test
    SOURCES   test/trino-protocol-test.cpp
    INCLUDES  src
    LIBS      trino-query
)
add_test(NAME trino-protocol-test COMMAND trino-protocol-test)

# Opt-in: needs a live coordinator (TRINO_URI etc., see the source header).
# Exits 77 when TRINO_URI is unset, which ctest reports as skipped.
tcmake_add_executable(trino-integration-test
    SOURCES  test/trino-integration-test.cpp
    LIBS     trino-query
)
add_test(NAME trino-integration-test COMMAND trino-integration-test)
set_tests_properties(trino-integration-test PROPERTIES SKIP_RETURN_CODE 77)
