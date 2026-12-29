#!/usr/bin/env bash
# Real GaussDB COPY and pgoutput cases need separate A and PG databases.
set -euo pipefail
cd "$(dirname "$0")/../.."

work=$(mktemp -d)
network=
container=
cleanup() {
    if [[ -n $container ]]; then docker rm -fv "$container" >/dev/null || true; fi
    if [[ -n $network ]]; then docker network rm "$network" >/dev/null || true; fi
    rm -rf "$work"
}
trap cleanup EXIT

version=506.0.0.b058
jar="gaussdbjdbc-$version.jar"
curl -fsSL --retry 3 --max-time 120 -o "$work/$jar" \
    "https://repo.maven.apache.org/maven2/com/huaweicloud/gaussdb/gaussdbjdbc/$version/$jar"
sha512=5f7795450a61eaa127891414b24835e6132c36922b6dffe29c9169005134c8f33e145e7710ee2ddb9292117039364880185c506442676d9a4fa610097125a0f7
echo "$sha512  $work/$jar" | sha512sum -c -

# This image contains the kernel and tools, but has no database entrypoint.
# Pin the linux/amd64 manifest, and start the database as the image's omm user.
image=apecloud/gaussdb@sha256:e03931c4fb223f3751649efbdc5a145117c76041d4ea34af1e7c3d9c812c4a02
network=$(docker network create "jync-gaussdb-${work##*/}")
admin="Aa9_$(openssl rand -hex 12)"
password="Jx7_$(openssl rand -hex 12)"
if [[ ${GITHUB_ACTIONS:-} == true ]]; then
    echo "::add-mask::$admin"
    echo "::add-mask::$password"
fi
container=$(INIT_PASSWORD="$admin" docker run -d --network "$network" -p 127.0.0.1::5432 \
    --user omm --cap-drop ALL --security-opt no-new-privileges --shm-size=1g \
    -e INIT_PASSWORD -e LD_LIBRARY_PATH=/opt/gaussdb/app/lib -e PGDATA=/home/omm/data \
    -e GAUSSLOG=/home/omm/log "$image" bash -eu -c "$(cat <<'BOOT'
mkdir -p "$GAUSSLOG"
gs_initdb -D "$PGDATA" --nodename=jync --locale=C -E UTF8 -w "$INIT_PASSWORD"
unset INIT_PASSWORD
cat >> "$PGDATA/postgresql.conf" <<CONF
listen_addresses = '*'
port = 5432
shared_buffers = 256MB
max_process_memory = 3GB
wal_level = logical
max_wal_senders = 4
max_replication_slots = 8
CONF
echo "host jync_a,jync_pg jync_app 0.0.0.0/0 sha256" >> "$PGDATA/pg_hba.conf"
exec gaussdb -D "$PGDATA"
BOOT
)")

gsql() {
    docker exec -i "$container" gsql -p 5432 -d "$1" -v ON_ERROR_STOP=1 "${@:2}"
}
deadline=$((SECONDS + 180))
until gsql postgres -A -t -c 'SHOW wal_level' 2>/dev/null | grep -qx logical; do
    if (( SECONDS >= deadline )) || [[ $(docker inspect -f '{{.State.Running}}' "$container") != true ]]; then
        echo "GaussDB did not become ready with logical decoding" >&2
        docker logs --tail 100 "$container" >&2
        exit 1
    fi
    sleep 2
done

gsql postgres <<<"CREATE USER jync_app WITH REPLICATION PASSWORD '$password';"
gsql postgres -c "CREATE DATABASE jync_a OWNER jync_app DBCOMPATIBILITY = 'A';"
gsql postgres -c "CREATE DATABASE jync_pg OWNER jync_app DBCOMPATIBILITY = 'PG';"
# GaussDB keeps the public schema owned by omm even for a database owner.
for database in jync_a jync_pg; do
    gsql "$database" -c "GRANT USAGE, CREATE ON SCHEMA public TO jync_app;"
done

address=$(docker port "$container" 5432/tcp)
export JYNC_GAUSSDB_IT_URL="jdbc:gaussdb://$address/jync_a"
export JYNC_GAUSSDB_IT_PG_URL="jdbc:gaussdb://$address/jync_pg"
export JYNC_GAUSSDB_IT_USER=jync_app JYNC_GAUSSDB_IT_PASSWORD="$password"
export JYNC_GAUSSDB_IT_SCHEMA=public JYNC_GAUSSDB_IT_JAR="$work/$jar"
bash scripts/ci/run-it.sh GaussDbCopyIT GaussDbCdcSourceIT
