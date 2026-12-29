#!/usr/bin/env bash
# Disposable source for one integration test. The test starts its PostgreSQL target.
set -euo pipefail
cd "$(dirname "$0")/../.."

case "${1:-}" in
    doris|elasticsearch) ;;
    *) echo "Usage: $0 {doris|elasticsearch}" >&2; exit 2 ;;
esac

work=$(mktemp -d)
container=
network=
cleanup() {
    if [[ -n $container ]]; then docker rm -fv "$container" >/dev/null || true; fi
    if [[ -n $network ]]; then docker network rm "$network" >/dev/null || true; fi
    rm -rf "$work"
}
trap cleanup EXIT

network=$(docker network create "jync-$1-${work##*/}")
password=$(openssl rand -hex 20)
if [[ ${GITHUB_ACTIONS:-} == true ]]; then echo "::add-mask::$password"; fi

wait_for_source() {
    local deadline=$((SECONDS + 180))
    until "$@" >/dev/null 2>&1; do
        if (( SECONDS >= deadline )) || [[ $(docker inspect -f '{{.State.Running}}' "$container") != true ]]; then
            echo "Source did not become ready" >&2
            docker logs --tail 60 "$container" >&2
            return 1
        fi
        sleep 2
    done
}

doris_ready() {
    # The image's built-in check waits for both FE and BE.
    [[ $(docker inspect -f '{{.State.Health.Status}}' "$container") == healthy ]]
}

if [[ $1 == doris ]]; then
    container=$(docker run -d --network "$network" -p 127.0.0.1::9030 apache/doris:all-in-one-4.1.3)
    wait_for_source doris_ready
    docker exec -i "$container" mysql -uroot -h127.0.0.1 -P9030 <<SQL
CREATE DATABASE jync_it;
CREATE USER 'jync_it'@'%' IDENTIFIED BY '$password';
GRANT SELECT_PRIV, LOAD_PRIV, CREATE_PRIV, DROP_PRIV ON jync_it.* TO 'jync_it'@'%';
SQL
    address=$(docker port "$container" 9030/tcp)
    export JYNC_DORIS_IT_URL="jdbc:mysql://$address/jync_it?sslMode=DISABLED&serverTimezone=UTC"
    export JYNC_DORIS_IT_USER=jync_it JYNC_DORIS_IT_PASSWORD="$password"
    bash scripts/ci/run-it.sh DorisSourceIT
else
    version=8.19.8
    jar="x-pack-sql-jdbc-$version.jar"
    curl -fsSL --retry 3 --max-time 120 -o "$work/$jar" \
        "https://artifacts.elastic.co/maven/org/elasticsearch/plugin/x-pack-sql-jdbc/$version/$jar"
    sha512=fe761c1806dc6530349ca20d5fb04b813b902fcfaff789dbd69a33b7397e286373adb1adf1a4a355a2fabc0f0c39541b6d4aace759319311c94e9144311c6506
    echo "$sha512  $work/$jar" | sha512sum -c -

    # SQL JDBC requires the official trial on this disposable single-node cluster.
    admin=$(openssl rand -hex 20)
    if [[ ${GITHUB_ACTIONS:-} == true ]]; then echo "::add-mask::$admin"; fi
    container=$(ELASTIC_PASSWORD="$admin" docker run -d --network "$network" -p 127.0.0.1::9200 \
        -e ELASTIC_PASSWORD -e discovery.type=single-node -e xpack.license.self_generated.type=trial \
        -e xpack.security.enabled=true -e xpack.security.http.ssl.enabled=false \
        -e 'ES_JAVA_OPTS=-Xms768m -Xmx768m' "docker.elastic.co/elasticsearch/elasticsearch:$version")
    address=$(docker port "$container" 9200/tcp)
    base="http://$address"
    es() {
        curl -fsS --max-time 30 -u "elastic:$admin" -H 'Content-Type: application/json' "$@"
    }
    wait_for_source es "$base/_cluster/health?wait_for_status=yellow&timeout=3s"
    es -X PUT "$base/_security/role/jync_it" -d \
        '{"cluster":["monitor"],"indices":[{"names":["jync_it_sync"],"privileges":["all"]}]}'
    es -X PUT "$base/_security/user/jync_it" -d @- <<JSON
{"password":"$password","roles":["jync_it"]}
JSON
    export JYNC_ES_IT_DRIVER_JAR="$work/$jar" JYNC_ES_IT_INDEX=jync_it_sync
    export JYNC_ES_IT_URL="jdbc:es://$base" JYNC_ES_IT_USER=jync_it JYNC_ES_IT_PASSWORD="$password"
    bash scripts/ci/run-it.sh ElasticsearchSqlSourceIT
fi
