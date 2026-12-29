#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."

# Pin the linux/amd64 DM8 image used in ConfigMigrationDmIT.
image=xuxuclassmate/dameng@sha256:c4088323442747a45d58bd33ef59e657c9b85f9e7dd956ba60b36d04a35b141d
password="Dm8$(openssl rand -hex 12)"
if [[ ${GITHUB_ACTIONS:-} == true ]]; then
    echo "::add-mask::$password"
fi

id=$(SYSDBA_PWD="$password" docker run -d -p 127.0.0.1::5236 \
    -e SYSDBA_PWD -e INSTANCE_NAME=instance "$image")
trap 'docker rm -fv "$id" >/dev/null' EXIT

# disql can exit successfully even on a SQL error. Check the query result
# separately, with a marker that cannot appear in the echoed input.
ready() {
    timeout 10 docker exec -i -w /opt/dmdbms/bin "$id" ./disql /nolog 2>&1 <<SQL | grep -F 'JYNC_READY' >/dev/null
CONN SYSDBA/"$password"@127.0.0.1:5236
SELECT 'JYNC_' || 'READY' FROM DUAL;
EXIT
SQL
}

deadline=$((SECONDS + 300))
until ready; do
    if (( SECONDS >= deadline )) || [[ $(docker inspect -f '{{.State.Running}}' "$id") != true ]]; then
        echo "DM8 did not become ready" >&2
        docker logs --tail 40 "$id" >&2
        exit 1
    fi
    sleep 2
done

address=$(docker port "$id" 5236/tcp)
export JYNC_DM_IT_URL="jdbc:dm://$address"
export JYNC_DM_IT_USER=SYSDBA JYNC_DM_IT_SCHEMA=SYSDBA JYNC_DM_IT_PASSWORD="$password"
bash scripts/ci/run-it.sh 'IncrementalBulkStagingIT#dmIncrementalStagingAndGuard'
