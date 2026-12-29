#!/usr/bin/env bash
# Run one integration group against disposable databases on the runner.
set -euo pipefail
cd "$(dirname "$0")/../.."

containers=()
cleanup() {
    if (( ${#containers[@]} )); then
        docker rm -fv "${containers[@]}" >/dev/null
    fi
}
trap cleanup EXIT

user=jync_app
password=$(openssl rand -hex 20)
if [[ ${GITHUB_ACTIONS:-} == true ]]; then
    echo "::add-mask::$password"
fi

# Probe the application database over TCP. The images' temporary bootstrap
# servers can accept socket connections before initialization has finished.
wait_for_database() {
    local id=$1 deadline=$((SECONDS + 120))
    shift
    until docker exec "$id" "$@" >/dev/null 2>&1; do
        if (( SECONDS >= deadline )) || [[ $(docker inspect -f '{{.State.Running}}' "$id") != true ]]; then
            echo "Database did not become ready" >&2
            docker logs --tail 60 "$id" >&2
            return 1
        fi
        sleep 2
    done
}

start_postgres() {
    local id address
    id=$(POSTGRES_PASSWORD="$password" docker run -d -p 127.0.0.1::5432 \
        -e POSTGRES_USER="$user" -e POSTGRES_PASSWORD -e POSTGRES_DB=jync postgres:16)
    containers+=("$id")
    wait_for_database "$id" sh -c 'PGPASSWORD="$POSTGRES_PASSWORD" psql -h 127.0.0.1 -U "$POSTGRES_USER" -d jync -c "SELECT 1"'
    address=$(docker port "$id" 5432/tcp)
    export "$1=jdbc:postgresql://$address/jync"
}

start_mysql() {
    local id address
    id=$(MYSQL_ROOT_PASSWORD="$(openssl rand -hex 20)" MYSQL_PASSWORD="$password" \
        docker run -d -p 127.0.0.1::3306 -e MYSQL_ROOT_PASSWORD -e MYSQL_USER="$user" \
        -e MYSQL_PASSWORD -e MYSQL_DATABASE=test mysql:8.4 "${@:2}")
    containers+=("$id")
    wait_for_database "$id" sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -h 127.0.0.1 -u "$MYSQL_USER" test -e "SELECT 1"'
    address=$(docker port "$id" 3306/tcp)
    # Custom URLs replace the MySQL preset. Count only changed rows so replaying
    # an unchanged ON DUPLICATE KEY UPDATE reports zero, as in DatabaseType.MYSQL.
    export "$1=jdbc:mysql://$address/test?serverTimezone=UTC&useAffectedRows=true"
}

case "${1:-}" in
    parallel)
        start_postgres JYNC_PG_INC_SRC_URL
        start_postgres JYNC_PG_INC_DST_URL
        export JYNC_PG_INC_USER="$user" JYNC_PG_INC_PASSWORD="$password" JYNC_PG_INC_SCHEMA=public
        bash scripts/ci/run-it.sh IncrementalParallelPgCopyIT IncrementalPgCopyIT \
            'IncrementalBulkStagingIT#postgresCrossServerIncrementalStagingAndGuard' \
            IncrementalParallelPgCopyFallbackIT ParallelCopyFaultInjectionIT \
            IncrementalParallelDirectBatchFaultIT EtlBatchParallelRealFaultIT \
            EtlBatchParallelFaultMatrixIT ConcurrencySoakIT
        ;;
    mysql)
        start_mysql JYNC_MYSQL_INC_SRC_URL
        start_mysql JYNC_MYSQL_INC_DST_URL --local-infile=1
        export JYNC_MYSQL_INC_USER="$user" JYNC_MYSQL_INC_PASSWORD="$password"
        bash scripts/ci/run-it.sh IncrementalParallelIT \
            'IncrementalBulkStagingIT#mysqlCrossServerIncrementalStagingAndGuard'
        ;;
    fallback)
        start_postgres JYNC_PG_FALLBACK_IT_URL
        export JYNC_PG_FALLBACK_IT_USER="$user" JYNC_PG_FALLBACK_IT_PASSWORD="$password"
        export JYNC_PG_FALLBACK_IT_SCHEMA=public
        bash scripts/ci/run-it.sh PgSameInstanceDirectFallbackIT
        ;;
    binary)
        start_postgres JYNC_PGBIN_IT_SRC_URL
        start_postgres JYNC_PGBIN_IT_DST_URL
        # The Infinity/NaN case requires native PostgreSQL on both ends.
        export JYNC_PGBIN_IT_SRC_TYPE=POSTGRESQL JYNC_PGBIN_IT_DST_TYPE=POSTGRESQL
        export JYNC_PGBIN_IT_SRC_USER="$user" JYNC_PGBIN_IT_DST_USER="$user"
        export JYNC_PGBIN_IT_SRC_PASSWORD="$password" JYNC_PGBIN_IT_DST_PASSWORD="$password"
        export JYNC_PGBIN_IT_SRC_SCHEMA=public JYNC_PGBIN_IT_DST_SCHEMA=public
        bash scripts/ci/run-it.sh PgBinaryCopyExtendedMatrixIT
        ;;
    *)
        echo "Usage: $0 {parallel|mysql|fallback|binary}" >&2
        exit 2
        ;;
esac
