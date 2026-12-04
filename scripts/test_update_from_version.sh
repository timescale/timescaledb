#!/usr/bin/env bash

# During the update test the following databases will be created:
# - baseline: fresh installation of $TO_VERSION
# - updated: install $FROM_VERSION, update to $TO_VERSION
# - restored: restore from updated dump
#
# UPDATE_MODE controls how the "updated" database is updated:
# - direct (default): jump straight from $FROM_VERSION to $TO_VERSION
# - singlestep: update through every intermediate version one at a time

set -xeu

FROM_VERSION=${FROM_VERSION:-$(grep '^previous_version ' version.config | awk '{ print $3 }')}
TO_VERSION=${TO_VERSION:-$(grep '^version ' version.config | awk '{ print $3 }')}

TEST_VERSION=${TEST_VERSION:-v10}
UPDATE_MODE=${UPDATE_MODE:-direct}

OUTPUT_DIR=${OUTPUT_DIR:-update_test/${FROM_VERSION}_to_${TO_VERSION}_${UPDATE_MODE}}
PGDATA="${OUTPUT_DIR}/data"
# The server only listens on a unix socket. TCP ports in the range used for
# outgoing connections can be taken by the clients of tests running in
# parallel. The port still has to be unique, since it names the socket file.
UNIX_SOCKET_DIR=/tmp
PGHOST=${UNIX_SOCKET_DIR}
PGPORT=${PGPORT:-$(python -c 'import socket; s=socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1) ; s.bind(("", 0)); print(s.getsockname()[1]); s.close()')}
PGDATABASE=postgres

export PGHOST PGPORT PGDATABASE PGDATA

run_sql() {
  local db=${2:-$PGDATABASE}
  psql -X -q --echo-queries -d "${db}" -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -v WITH_ROLES=true -v WITH_SUPERUSER=true -v WITH_CHUNK=true -v UPDATE_MODE="${UPDATE_MODE}" -c "${1}"
}

run_sql_file() {
  local db=${2:-$PGDATABASE}
  psql -X -q --echo-queries -d "${db}" -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -v WITH_ROLES=true -v WITH_SUPERUSER=true -v WITH_CHUNK=true -v UPDATE_MODE="${UPDATE_MODE}" -f "${1}"
}

check_version() {
  psql -X -c "DO \$\$BEGIN PERFORM from pg_available_extension_versions WHERE name='timescaledb' AND version='$1'; IF NOT FOUND THEN RAISE 'Version $1 not available'; END IF; END\$\$;" > /dev/null
}

# Single-step transitions that are known to be broken when applied on their own
# (e.g. an old release script that predates a later fix).
SINGLESTEP_SKIP=(
  # The 2.14.0 update script fails on tables with dropped columns; this was
  # fixed in 2.15.0, so skip the broken edges and step straight to 2.15.0.
  "2.13.1--2.14.0"
  "2.13.1--2.14.1"
  "2.13.1--2.14.2"
)

# Updates starting before 2.15 carry a fixture that the 2.28.0 and 2.28.1 update
# scripts can't migrate (int->bigint view change); the 2.28.2 update script handles
# it, so step from 2.27.2 straight to 2.28.2 when updating from <2.15.
FROM_MINOR="$(echo "${FROM_VERSION}" | awk -F. '{print $2}')"
if [ "${FROM_MINOR}" -lt 15 ]; then
  SINGLESTEP_SKIP+=("2.27.2--2.28.0" "2.27.2--2.28.1")
fi

if [ "${FROM_MINOR}" -ge 26 ]; then
  SINGLESTEP_SKIP+=("2.27.2--2.28.0" "2.27.2--2.28.1")
fi

# Update the current database one version at a time from FROM_VERSION to
# TO_VERSION, exercising every intermediate update script. We can't step through
# the versions in numeric order because back-patch releases (e.g. 2.21.4 was
# released after 2.22.0) have no update script to the next numeric version.
# Instead we repeatedly move to the lowest version reachable from the current
# one through a single update script, ignoring transitions listed in
# SINGLESTEP_SKIP.
singlestep_update() {
  local current="${FROM_VERSION}" next skip_clause=""
  if [ ${#SINGLESTEP_SKIP[@]} -gt 0 ]; then
    local quoted
    quoted=$(printf "'%s'," "${SINGLESTEP_SKIP[@]}")
    skip_clause="AND source || '--' || target NOT IN (${quoted%,})"
  fi
  while [ "${current}" != "${TO_VERSION}" ]; do
    next=$(psql -X -At -d "${PGDATABASE}" -c "
      SELECT target FROM pg_extension_update_paths('timescaledb')
      WHERE source = '${current}' AND path = source || '--' || target
        ${skip_clause}
        AND string_to_array(regexp_replace(target, '[^0-9.].*\$', ''), '.')::int[]
            > string_to_array(regexp_replace('${current}', '[^0-9.].*\$', ''), '.')::int[]
      ORDER BY string_to_array(regexp_replace(target, '[^0-9.].*\$', ''), '.')::int[]
      LIMIT 1")
    if [ -z "${next}" ]; then
      echo "No update path forward from ${current} to ${TO_VERSION} (dead end at ${current})" >&2
      exit 1
    fi
    run_sql "ALTER EXTENSION timescaledb UPDATE TO \"${next}\";"
    current="${next}"
  done
}

trap cleanup EXIT

cleanup() {
    # Save status here so that we can return the status of the last
    # command in the script and not the last command of the cleanup
    # function
    local status="$?"
    set +e # do not exit immediately on failure in cleanup handler
    pg_ctl stop > /dev/null
    rm -rf "${PGDATA}"
    exit ${status}
}

mkdir -p "${OUTPUT_DIR}"
rm -rf "${OUTPUT_DIR}/data"
mkdir -p "${OUTPUT_DIR}/data"

initdb > "${OUTPUT_DIR}/initdb.log" 2>&1

# Don't try to wrap the settings, pg_ctl can't handle newlines there.
pg_ctl -l "${OUTPUT_DIR}/postgres.log" start -o "-c listen_addresses= -c unix_socket_directories=${UNIX_SOCKET_DIR} -c timezone=GMT -c client_min_messages=warning -c port=${PGPORT} -c max_prepared_transactions=100 -c shared_preload_libraries=timescaledb -c timescaledb.telemetry_level=off -c timescaledb.enable_compression_ratio_warnings=off -c max_worker_processes=0 -c log_statement=all"

pg_isready -t 30 > /dev/null

echo -e "\nUpdate test version ${TEST_VERSION} (${UPDATE_MODE}) for ${FROM_VERSION} -> ${TO_VERSION}\n"

# caller should ensure that the versions are available
check_version "${FROM_VERSION}"
check_version "${TO_VERSION}"
if [ "${FROM_VERSION}" = "2.30.2" ] && [ "${TO_VERSION}" = "$(awk '/^version / {print $3}' version.config)" ]; then
  # The historical ACL regression uses the released 2.30.2 -> 2.31.0 script.
  check_version "2.31.0"
fi

run_sql_file test/sql/updates/setup.roles.sql > /dev/null

echo "Creating baseline database"
{
  run_sql "CREATE DATABASE baseline;"
  PGDATABASE=baseline
  run_sql "CREATE EXTENSION timescaledb VERSION \"${TO_VERSION}\";"
  run_sql_file test/sql/updates/pre.testing.sql
  run_sql_file test/sql/updates/setup.${TEST_VERSION}.sql
  run_sql "CHECKPOINT;"
  run_sql_file test/sql/updates/setup.check.sql
} > "${OUTPUT_DIR}/baseline.log" 2>&1

echo "Creating updated database"
{
  run_sql "CREATE DATABASE updated;" > "${OUTPUT_DIR}/updated.log"
  PGDATABASE=updated
  run_sql "CREATE EXTENSION timescaledb VERSION \"${FROM_VERSION}\";"
  run_sql_file test/sql/updates/pre.testing.sql
  run_sql_file test/sql/updates/setup.${TEST_VERSION}.sql
  run_sql "CHECKPOINT;" >> "${OUTPUT_DIR}/updated.log"
  # Checking locks requires loader version 2.29.0+
  CHECK_LOCKS=""
  if [ "$(echo "${FROM_VERSION}" | awk -F. '{print $2}')" -ge 29 ]; then
    CHECK_LOCKS=1
  fi
  if [ "${UPDATE_MODE}" = singlestep ]; then
    singlestep_update
  elif [ -n "${CHECK_LOCKS}" ]; then
    # Run update inside transaction and dump locks it holds
    psql -X -d updated -v ON_ERROR_STOP=1 > "${OUTPUT_DIR}/update_locks.log" 2>&1 <<SQL
BEGIN;
ALTER EXTENSION timescaledb UPDATE TO "${TO_VERSION}";
\pset pager off
-- Count distinct relations locked per schema so a relation locked in several
-- modes (e.g. chunk) is counted once instead of once per lock mode.
SELECT coalesce(n.nspname, '(dropped/rebuilt relation)') AS schema,
       count(DISTINCT l.relation) AS relations
FROM pg_locks l
LEFT JOIN pg_class c ON c.oid = l.relation
LEFT JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE l.pid = pg_backend_pid()
  AND l.locktype = 'relation'
GROUP BY 1
ORDER BY relations DESC;
COMMIT;
SQL
    LOCKS_HELD=$(awk -F'|' '/\|/ && $2 ~ /^ *[0-9]+ *$/ {s+=$2} END {print s}' "${OUTPUT_DIR}/update_locks.log")
    INTERNAL_LOCKS=$(awk -F'|' '$1 ~ /_timescaledb_internal/ {gsub(/ /,"",$2); print $2}' "${OUTPUT_DIR}/update_locks.log")
  else
    run_sql "ALTER EXTENSION timescaledb UPDATE TO \"${TO_VERSION}\";"
  fi
  run_sql_file test/sql/updates/setup.check.sql
} > "${OUTPUT_DIR}/updated.log" 2>&1

if [ -n "${CHECK_LOCKS}" ] && [ "${UPDATE_MODE}" != singlestep ]; then
  echo "Locks held by the update transaction (${FROM_VERSION} -> ${TO_VERSION}): ${LOCKS_HELD:-n/a} (_timescaledb_internal: ${INTERNAL_LOCKS:-0})"

  if [ "${LOCKS_HELD:-0}" -gt 200 ]; then
    echo "ERROR: update transaction locked ${LOCKS_HELD} relations, exceeding the limit of 200"
    exit 1
  fi
  if [ "${INTERNAL_LOCKS:-0}" -gt 50 ]; then
    echo "ERROR: update transaction locked ${INTERNAL_LOCKS} relations in _timescaledb_internal, exceeding the limit of 50"
    exit 1
  fi
fi

echo "Creating restored database"
{
  run_sql "CREATE DATABASE restored;"
  PGDATABASE=restored
  run_sql "CREATE EXTENSION timescaledb VERSION \"${TO_VERSION}\";"
  run_sql "ALTER DATABASE restored SET timescaledb.restoring='on';"
  pg_dump -Fc -d updated > "${OUTPUT_DIR}/updated.dump"
  pg_restore -d restored "${OUTPUT_DIR}/updated.dump"
  run_sql "ALTER DATABASE restored RESET timescaledb.restoring;"
} > "${OUTPUT_DIR}/restored.log" 2>&1

run_sql_file test/sql/updates/post.${TEST_VERSION}.sql baseline > "${OUTPUT_DIR}/post.baseline.log"
run_sql_file test/sql/updates/post.${TEST_VERSION}.sql updated > "${OUTPUT_DIR}/post.updated.log"
run_sql_file test/sql/updates/post.${TEST_VERSION}.sql restored > "${OUTPUT_DIR}/post.restored.log"

sed -i -E -e 's!"*_ts_meta_v2_bl[0-9A-Za-z]+_([_0-9A-Za-z]+)"*!regress-test-bloom_\1!g' \
    "${OUTPUT_DIR}"/post.*.log

diff -u "${OUTPUT_DIR}/post.baseline.log" "${OUTPUT_DIR}/post.updated.log" | tee "${OUTPUT_DIR}/baseline_vs_updated.diff"
if [ ! -s "${OUTPUT_DIR}/baseline_vs_updated.diff" ]; then
  rm "${OUTPUT_DIR}/baseline_vs_updated.diff"
fi
diff -u "${OUTPUT_DIR}/post.baseline.log" "${OUTPUT_DIR}/post.restored.log" | tee "${OUTPUT_DIR}/baseline_vs_restored.diff"
if [ ! -s "${OUTPUT_DIR}/baseline_vs_restored.diff" ]; then
  rm "${OUTPUT_DIR}/baseline_vs_restored.diff"
fi

if [ -f "${OUTPUT_DIR}/baseline_vs_updated.diff" ] || [ -f "${OUTPUT_DIR}/baseline_vs_restored.diff" ]; then
  echo "Update test for ${FROM_VERSION} -> ${TO_VERSION} failed"
  exit 1
fi

# Test initial privilege dependencies against the new update scripts. Downgrades
# use the target release's scripts, which predate this fix.
if [ "${TO_VERSION}" = "$(awk '/^version / {print $3}' version.config)" ]; then
  run_sql "CREATE DATABASE init_privs;"
  psql -X -d init_privs -v ON_ERROR_STOP=1 \
    -v FROM_VERSION="${FROM_VERSION}" -v TO_VERSION="${TO_VERSION}" \
    -f test/sql/updates/init_privs.sql > "${OUTPUT_DIR}/init_privs.log" 2>&1
  # Dump after role cleanup: a successful DROP ROLE alone does not prove that
  # current ACLs no longer refer to its OID, especially after catalog rebuilds.
  {
    pg_dump -Fc -d init_privs > "${OUTPUT_DIR}/init_privs.dump"
    run_sql "CREATE DATABASE init_privs_restored;"
    psql -X -d init_privs_restored -v ON_ERROR_STOP=1 -v TO_VERSION="${TO_VERSION}" \
      -f test/sql/updates/init_privs_restore.sql
    run_sql "ALTER DATABASE init_privs_restored SET timescaledb.restoring='on';"
    pg_restore --exit-on-error -d init_privs_restored "${OUTPUT_DIR}/init_privs.dump"
    run_sql "ALTER DATABASE init_privs_restored RESET timescaledb.restoring;"
    run_sql "SELECT check_init_privs();" init_privs_restored
    run_sql "DROP DATABASE init_privs_restored;"
  } > "${OUTPUT_DIR}/init_privs_restore.log" 2>&1
  run_sql "DROP DATABASE init_privs;"
  run_sql "DROP ROLE initacl_keep, initacl_restore;"

  # This update path leaves chunk_id_seq in place, allowing a concurrent
  # catalog write to force EvalPlanQual while restoring its saved ACLs.
  if [ "${FROM_VERSION}" = "2.31.0" ]; then
    isolationtester=${PG_ISOLATION_TESTER:-$(pg_config --pkglibdir)/pgxs/src/test/isolation/isolationtester}
    server_version_num=$(psql -XAt -c 'SHOW server_version_num')
    for initial in false true; do
      if [ "${initial}" = true ] && [ "${server_version_num}" -lt 170000 ]; then
        continue
      fi
      for stale in false true; do
        db="acl_concurrent_${initial}_${stale}"
        run_sql "CREATE DATABASE ${db};"
        sed -e "s/@FROM_VERSION@/${FROM_VERSION}/g" -e "s/@TO_VERSION@/${TO_VERSION}/g" \
          -e "s/@INITIAL@/${initial}/g" -e "s/@STALE@/${stale}/g" \
          test/sql/updates/acl_restore_concurrent.spec.in > "${OUTPUT_DIR}/${db}.spec"
        PG_TEST_TIMEOUT_DEFAULT=30 "${isolationtester}" "dbname=${db}" \
          < "${OUTPUT_DIR}/${db}.spec" > "${OUTPUT_DIR}/${db}.log" 2>&1
        # isolationtester reports SQL errors in its output, not its exit code.
        if grep -Eq '^(ERROR|FATAL):' "${OUTPUT_DIR}/${db}.log"; then
          cat "${OUTPUT_DIR}/${db}.log"
          exit 1
        fi
        grep -q 'step upgrade:.*<waiting' "${OUTPUT_DIR}/${db}.log"
        run_sql_file test/sql/updates/acl_restore_concurrent_check.sql "${db}" \
          > "${OUTPUT_DIR}/${db}.check.log" 2>&1
        run_sql "DROP DATABASE ${db};"
        run_sql "DROP ROLE acl_epq_missing, acl_epq_stale, acl_epq_concurrent;"
      done
    done
  fi

  # Reproduce catalog damage through a released update before applying the fix.
  if [ "${FROM_VERSION}" = "2.30.2" ]; then
    run_sql "CREATE DATABASE init_privs_legacy;"
    psql -X -d init_privs_legacy -v ON_ERROR_STOP=1 -v TO_VERSION="${TO_VERSION}" \
      -f test/sql/updates/init_privs_legacy.sql > "${OUTPUT_DIR}/init_privs_legacy.log" 2>&1
    run_sql "DROP DATABASE init_privs_legacy;"
    run_sql "DROP ROLE initacl_legacy_keep;"

    {
      run_sql "CREATE DATABASE init_privs_chain;"
      psql -X -d init_privs_chain -v ON_ERROR_STOP=1 -v TO_VERSION="${TO_VERSION}" \
        -f test/sql/updates/init_privs_grant_chain.sql
      pg_dump -Fc -d init_privs_chain > "${OUTPUT_DIR}/init_privs_chain.dump"
      run_sql "CREATE DATABASE init_privs_chain_restored;"
      psql -X -d init_privs_chain_restored -v ON_ERROR_STOP=1 -v TO_VERSION="${TO_VERSION}" \
        -f test/sql/updates/init_privs_grant_chain_restore.sql
      run_sql "ALTER DATABASE init_privs_chain_restored SET timescaledb.restoring='on';"
      pg_restore --exit-on-error -d init_privs_chain_restored "${OUTPUT_DIR}/init_privs_chain.dump"
      run_sql "ALTER DATABASE init_privs_chain_restored RESET timescaledb.restoring;"
      run_sql "SELECT check_init_privs_grant_chain();" init_privs_chain_restored
      run_sql "DROP DATABASE init_privs_chain_restored;"
      run_sql "DROP DATABASE init_privs_chain;"
      run_sql "DROP ROLE initacl_chain_middle, initacl_chain_leaf;"
    } > "${OUTPUT_DIR}/init_privs_chain.log" 2>&1
  fi
fi
