#!/usr/bin/env bash
# Exercise the method-level gates not covered by the PostgreSQL and MySQL jobs.
set -euo pipefail
cd "$(dirname "$0")/../.."
password="Jync9$(openssl rand -hex 10)"
if [[ ${GITHUB_ACTIONS:-} == true ]]; then echo "::add-mask::$password"; fi

case "${1:-}" in
    oracle)
        id=$(ORACLE_PASSWORD="$password" APP_USER_PASSWORD="$password" docker run -d \
            -p 127.0.0.1::1521 -e ORACLE_PASSWORD -e APP_USER=JYNC_APP -e APP_USER_PASSWORD \
            gvenzl/oracle-free:23)
        ready() { docker exec "$id" healthcheck.sh; }
        ;;
    sqlserver)
        id=$(MSSQL_SA_PASSWORD="$password" docker run -d -p 127.0.0.1::1433 \
            -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD mcr.microsoft.com/mssql/server:2022-latest)
        ready() {
            docker exec "$id" sh -c 'SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" \
                /opt/mssql-tools18/bin/sqlcmd -S localhost -C -U sa -b -Q "SELECT 1"'
        }
        ;;
    *) echo "Usage: $0 {oracle|sqlserver}" >&2; exit 2 ;;
esac
trap 'docker rm -fv "$id" >/dev/null' EXIT
deadline=$((SECONDS + 600))
until ready >/dev/null 2>&1; do
    if (( SECONDS >= deadline )) || [[ $(docker inspect -f '{{.State.Running}}' "$id") != true ]]; then
        docker logs --tail 50 "$id" >&2
        exit 1
    fi
    sleep 3
done

if [[ $1 == oracle ]]; then
    export JYNC_ORACLE_IT_URL="jdbc:oracle:thin:@//$(docker port "$id" 1521/tcp)/FREEPDB1"
    export JYNC_ORACLE_IT_USER=JYNC_APP JYNC_ORACLE_IT_PASSWORD="$password"
    bash scripts/ci/run-it.sh 'IncrementalBulkStagingIT#oracleIncrementalStagingAndGuard'
else
    docker exec "$id" sh -c 'SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" \
        /opt/mssql-tools18/bin/sqlcmd -S localhost -C -U sa -b -Q "CREATE DATABASE jync_it"'
    export JYNC_SQLSERVER_IT_URL="jdbc:sqlserver://$(docker port "$id" 1433/tcp);databaseName=jync_it;encrypt=true;trustServerCertificate=true"
    export JYNC_SQLSERVER_IT_USER=sa JYNC_SQLSERVER_IT_PASSWORD="$password"
    bash scripts/ci/run-it.sh 'IncrementalBulkStagingIT#sqlServerIncrementalStagingAndGuard'
fi
