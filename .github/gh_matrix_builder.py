#!/usr/bin/env python

#  This file and its contents are licensed under the Apache License 2.0.
#  Please see the included NOTICE for copyright information and
#  LICENSE-APACHE for a copy of the license.

# Python script to dynamically generate matrix for github action

# Since we want to run additional test configurations when triggered
# by a push to prerelease_test or by cron but github actions don't
# allow a dynamic matrix via yaml configuration, we generate the matrix
# with this python script. While we could always have the full matrix
# and have if checks on every step that would make the actual checks
# harder to browse because the workflow will have lots of entries and
# only by navigating into the individual jobs would it be visible
# if a job was actually run.

# We hash the .github directory to understand whether our Postgres build cache
# can still be used, and the __pycache__ files interfere with that, so don't
# create them.
import sys

sys.dont_write_bytecode = True

import json
import os
import random
import subprocess
from ci_settings import (
    PG16_EARLIEST,
    PG16_LATEST,
    PG17_EARLIEST,
    PG17_LATEST,
    PG18_EARLIEST,
    PG18_LATEST,
    PG19_LATEST,
    PG_LATEST,
)

# github event type which is either push, pull_request or schedule
event_type = sys.argv[1]
pull_request = event_type == "pull_request"

m = {
    "include": [],
}

# Some check are advisory and don't influence the summary, we run them in a
# separate job so that the summary doesn't have to wait for them.
m_advisory = {
    "include": [],
}

# Ignored tests that are known to be flaky or have known issues.
default_ignored_tests = {
    "telemetry",
    "net",
}

# Background worker tests depend on worker timing, so they stay off the slow
# valgrind and macOS runs.
bgw_tests = {
    "bgw_db_scheduler",
    "bgw_db_scheduler_fixed",
    "bgw_job_stat_history",
    "bgw_launcher",
}

# Some tests are ignored on PG earlier than 17 due to broken MergeAppend cost model there.
ignored_before_pg17 = default_ignored_tests | {"merge_append_partially_compressed"}

# Tests that we do not run as part of a Flake tests
flaky_exclude_tests = {
    # Not executed as a flake test since it easily exhausts available
    # background worker slots.
    "bgw_launcher",
    # Not executed as a flake test since it takes a very long time and
    # easily interferes with other tests.
    "bgw_scheduler_restart",
}

valgrind_exclude_tests = flaky_exclude_tests | default_ignored_tests | bgw_tests


# helper functions to generate matrix entries
# the release and apache config inherit from the
# debug config to reduce repetition
def build_debug_config(overrides):
    # llvm version and clang versions must match otherwise
    # there will be build errors this is true even when compiling
    # with gcc as clang is used to compile the llvm parts.
    #
    # Strictly speaking, WARNINGS_AS_ERRORS=ON is not needed here, but
    # we add it as a precaution. Intention is to have at least one
    # release and one debug build with WARNINGS_AS_ERRORS=ON so that we
    # capture warnings generated due to changes in the code base or the
    # compiler.
    base_config = dict(
        {
            "build_type": "Debug",
            "cc": "gcc",
            "clang": "clang",
            "coverage": False,
            "cxx": "g++",
            "extra_packages": "clang llvm llvm-dev",
            "ignored_tests": default_ignored_tests,
            "name": "Debug",
            "os": "ubuntu-24.04",
            "runner": "runs-on/fleet=linux-8cpu-x64-ubuntu24/env=ue1",
            "pg_extra_args": "--enable-debug --enable-cassert --with-llvm LLVM_CONFIG=llvm-config",
            "pg_extensions": "postgres_fdw test_decoding",
            "installcheck": True,
            "pginstallcheck": True,
            "tsdb_build_args": "-DWARNINGS_AS_ERRORS=ON",
        }
    )
    base_config.update(overrides)
    if base_config["os"] == "ubuntu-24.04":
        base_config.setdefault("runner", "")
    return base_config


# We build this release configuration with WARNINGS_AS_ERRORS=ON to
# make sure that we can build with -Werrors even for release
# builds. This will capture some cases where warnings are generated
# for release builds but not for debug builds.
def build_release_config(overrides):
    release_config = dict(
        {
            "name": "Release",
            "build_type": "RelWithDebInfo",
            "tsdb_build_args": "-DWARNINGS_AS_ERRORS=ON",
            "coverage": False,
        }
    )
    release_config.update(overrides)
    return build_debug_config(release_config)


def build_without_telemetry(overrides):
    config = dict(
        {
            "name": "ReleaseWithoutTelemetry",
            "coverage": False,
        }
    )
    config.update(overrides)
    config = build_release_config(config)
    config["tsdb_build_args"] += " -DUSE_TELEMETRY=OFF"
    return config


def build_apache_config(overrides):
    apache_config = dict(
        {
            "name": "ApacheOnly",
            "build_type": "RelWithDebInfo",
            "tsdb_build_args": "-DWARNINGS_AS_ERRORS=ON -DAPACHE_ONLY=1",
            "coverage": False,
        }
    )
    apache_config.update(overrides)
    return build_debug_config(apache_config)


def macos_config(overrides):
    macos_ignored_tests = bgw_tests | {
        "pg_dump",
        "compression_bgw",
        "compressed_collation",
        "collation_icu_bugs",
        "compressed_collation_icu",
        "hash_collation_icu",
    }
    openssl_path = "/usr/local/opt/openssl@3"
    base_config = dict(
        {
            "cc": "clang",
            "clang": "clang",
            "coverage": False,
            "cxx": "clang++",
            "extra_packages": "",
            "ignored_tests": default_ignored_tests.union(macos_ignored_tests),
            "os": "macos-15-intel",
            "runner": "macos-15-intel",
            "pg_extra_args": (
                " --enable-debug"
                f" --with-libraries={openssl_path}/lib"
                f" --with-includes={openssl_path}/include"
                " --without-icu"
            ),
            "pg_extensions": "postgres_fdw test_decoding",
            "pginstallcheck": True,
            "tsdb_build_args": (
                " -DASSERTIONS=ON" f" -DOPENSSL_ROOT_DIR={openssl_path}"
            ),
        }
    )
    if "ignored_tests" in overrides:
        overrides = dict(overrides)
        overrides["ignored_tests"] = overrides["ignored_tests"].union(
            macos_ignored_tests
        )
    base_config.update(overrides)
    return base_config


# always test debug build on latest of all supported pg versions
m["include"].append(
    build_debug_config({"pg": PG16_LATEST, "ignored_tests": ignored_before_pg17})
)

m["include"].append(build_debug_config({"pg": PG17_LATEST}))

m["include"].append(build_debug_config({"pg": PG18_LATEST, "coverage": True}))

m["include"].append(build_debug_config({"pg": PG19_LATEST}))

# Also test on ARM. The custom arm64 runner is only available in the
# timescale/timescaledb repository.
# See the available runners here:
# https://github.com/timescale/timescaledb/actions/runners
if os.environ.get("GITHUB_REPOSITORY") == "timescale/timescaledb":
    m["include"].append(
        build_debug_config(
            {
                "pg": PG18_LATEST,
                "os": "timescaledb-runner-arm64",
                "runner": "runs-on/fleet=linux-2cpu/env=ue1",
                # We need to enable ARM crypto extensions to build the vectorized grouping
                # code. The actual architecture for our ARM CI runner is reported as:
                # -imultiarch aarch64-linux-gnu - -mlittle-endian -mabi=lp64 -march=armv8.2-a+crypto+fp16+rcpc+dotprod
                "pg_extra_args": "--enable-debug --enable-cassert --without-llvm CFLAGS=-march=armv8.2-a+crypto",
            }
        )
    )

# test timescaledb with release config on latest postgres release in MacOS
# we only run compilation tests in pull requests.
m["include"].append(
    build_release_config(
        macos_config(
            {
                "pg": PG18_LATEST,
                "installcheck": not pull_request,
                "pginstallcheck": not pull_request,
            }
        )
    )
)

# Test latest postgres release without telemetry.
m["include"].append(
    build_without_telemetry(
        {
            "pg": PG18_LATEST,
        }
    )
)

# if this is not a pull request e.g. a scheduled run or a push
# to a specific branch like prerelease_test we add additional
# entries to the matrix
if not pull_request:
    # add debug test for first supported PG16 version
    m["include"].append(
        build_debug_config(
            {
                "pg": PG16_EARLIEST,
                "ignored_tests": ignored_before_pg17 | {"insert_single"},
            }
        )
    )

    # add debug test for first supported PG17 version
    if PG17_EARLIEST != PG17_LATEST:
        m["include"].append(
            build_debug_config(
                {
                    "pg": PG17_EARLIEST,
                    "ignored_tests": {"insert_single"},
                }
            )
        )

    # add debug test for first supported PG18 version
    if PG18_EARLIEST != PG18_LATEST:
        m["include"].append(build_debug_config({"pg": PG18_EARLIEST}))

    # add debug tests for timescaledb on latest postgres release in MacOS
    m["include"].append(
        build_debug_config(
            macos_config({"pg": PG16_LATEST, "ignored_tests": ignored_before_pg17})
        )
    )

    m["include"].append(build_debug_config(macos_config({"pg": PG17_LATEST})))

    m["include"].append(build_debug_config(macos_config({"pg": PG18_LATEST})))

    # add release test for latest pg releases
    m["include"].append(
        build_release_config({"pg": PG16_LATEST, "ignored_tests": ignored_before_pg17})
    )
    m["include"].append(build_release_config({"pg": PG17_LATEST}))

    m["include"].append(build_release_config({"pg": PG18_LATEST}))

    # add apache only test for latest pg versions
    for PG_LATEST_VER in PG_LATEST:
        m["include"].append(build_apache_config({"pg": PG_LATEST_VER}))

    # to discover issues with upcoming releases we run CI against
    # the stable branches of supported PG releases
    m["include"].append(
        build_debug_config(
            {
                "pg": 16,
                "ignored_tests": ignored_before_pg17,
                "snapshot": "snapshot",
            }
        )
    )
    m["include"].append(
        build_debug_config(
            {
                "pg": 17,
                "snapshot": "snapshot",
            }
        )
    )
    m["include"].append(
        build_debug_config(
            {
                "pg": 18,
                "snapshot": "snapshot",
            }
        )
    )
    m["include"].append(
        build_debug_config(
            {
                "pg": 19,
                "snapshot": "snapshot",
                "tsdb_build_args": "-DWARNINGS_AS_ERRORS=ON -DEXPERIMENTAL=ON",
            }
        )
    )
elif len(sys.argv) > 2:
    # Check if we need to check for the flaky tests. Determine which test files
    # have been changed in the PR. The sql files might include other files that
    # change independently, and might be .in templates, so it's easier to look
    # at the output files. They are also the same for the isolation tests.
    p = subprocess.Popen(
        f"git diff --name-only {sys.argv[2]} -- '**expected/*.out'",
        stdout=subprocess.PIPE,
        shell=True,
    )
    output, err = p.communicate()
    p_status = p.wait()
    if p_status != 0:
        print(
            f'git diff failed: code {p_status}, output "{output}", stderr "{err}"',
            file=sys.stderr,
        )
        sys.exit(1)
    tests = set()
    test_count = 0
    for f in output.decode().split("\n"):
        print(f)
        if not f:
            continue
        test_count += 1
        if test_count > 10:
            print(
                f"too many ({test_count}) changed tests, won't run the flaky check",
                file=sys.stderr,
            )
            print("full list:", file=sys.stderr)
            print(output, file=sys.stderr)
            tests = set()
            break
        basename = os.path.basename(f)
        split = basename.split(".")
        name = split[0]
        ext = split[-1]
        if ext == "out":
            # Account for the version number.
            tests.add(name)
        else:
            # Should've been filtered out above.
            print(
                f"unknown extension '{ext}' for test output file '{f}'", file=sys.stderr
            )
            sys.exit(1)

    if tests:
        to_run = [t for t in list(tests) if t not in flaky_exclude_tests] * 20
        # Skip the Flaky job when every changed test is excluded. Otherwise
        # TESTS="" makes `make installcheck` run the full suite, which exposes
        # pre-existing XX000s the per-test loop would never have touched.
        if to_run:
            random.shuffle(to_run)
            installcheck_args = f'TESTS="{" ".join(to_run)}"'
            m_advisory["include"].append(
                build_debug_config(
                    {
                        "coverage": False,
                        "installcheck_args": installcheck_args,
                        "name": "Flaky Check Debug",
                        "pg": PG18_LATEST,
                        "pginstallcheck": False,
                    }
                )
            )

        valgrind_tests = [t for t in tests if t not in valgrind_exclude_tests]
        if valgrind_tests:
            random.shuffle(valgrind_tests)
            m_advisory["include"].append(
                build_debug_config(
                    {
                        "coverage": False,
                        "installcheck_args": f'TESTS="{" ".join(valgrind_tests)}"',
                        "name": "Valgrind Changed Tests Debug",
                        "pg": PG18_LATEST,
                        "pginstallcheck": False,
                        "valgrind": True,
                        "extra_packages": "clang llvm llvm-dev valgrind",
                        "tsdb_build_args": "-DWARNINGS_AS_ERRORS=ON -DTEST_TIMEOUT=600",
                        "pg_extra_args": (
                            "--enable-debug --enable-cassert "
                            "--with-llvm LLVM_CONFIG=llvm-config "
                            'CFLAGS="-gdwarf-4 -Og -DUSE_VALGRIND"'
                        ),
                    }
                )
            )

# generate commands to set github action variables
with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
    print(str.format("matrix={0}", json.dumps(m, default=list)), file=output)
    print(
        str.format("matrix_advisory={0}", json.dumps(m_advisory, default=list)),
        file=output,
    )
