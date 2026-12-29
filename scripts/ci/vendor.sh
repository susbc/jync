#!/usr/bin/env bash
# Disposable instances of the images used in the project's verification matrix.
set -euo pipefail
cd "$(dirname "$0")/../.."

container=
cleanup() {
    if [[ -n $container ]]; then docker rm -fv "$container" >/dev/null || true; fi
}
trap cleanup EXIT

password="Jc7$(openssl rand -hex 12)"
if [[ ${1:-} == yashan ]]; then password+='#'; fi
if [[ ${GITHUB_ACTIONS:-} == true ]]; then echo "::add-mask::$password"; fi

wait_for_startup() {
    local deadline=$((SECONDS + 300))
    until docker logs "$container" 2>&1 | grep -F "$1" >/dev/null; do
        if (( SECONDS >= deadline )) || [[ $(docker inspect -f '{{.State.Running}}' "$container") != true ]]; then
            echo "Database startup failed while waiting for $1" >&2
            docker logs --tail 60 "$container" >&2
            return 1
        fi
        sleep 3
    done
}

case "${1:-}" in
    kingbase)
        # if010/kingbase:v009r001c001b0025, as in MetadataStoreKingbaseIT.
        image=if010/kingbase@sha256:b59ae9f1abca31d1060eac4fb507709b75645f9bf2480188d756657bd4765e88
        container=$(PASSWORD="$password" docker run -d --platform linux/amd64 -p 127.0.0.1::54321 \
            -e DB_MODE=pg -e ENABLE_CI=no -e DB_USER=system -e PASSWORD "$image")
        wait_for_startup 'server started'
        address=$(docker port "$container" 54321/tcp)
        export JYNC_KINGBASE_IT_URL="jdbc:kingbase8://$address/test"
        export JYNC_KINGBASE_IT_USER=system JYNC_KINGBASE_IT_PASSWORD="$password"
        export JYNC_KINGBASE_IT_SOURCE_SCHEMA=jync_it_src JYNC_KINGBASE_IT_TARGET_SCHEMA=jync_it_tgt
        bash scripts/ci/run-it.sh KingbasePollingIT MongoToKingbaseByteBudgetIT
        ;;
    yashan)
        # yasdb/yashandb:23.4.7.100. YStream needs an ARCHIVELOG primary.
        image=yasdb/yashandb@sha256:17922f81a609f470ba70962d566e4a602701ede858f295ca3c028a421acca0ed
        container=$(SYS_PASSWD="$password" docker run -d -p 127.0.0.1::1688 -e SYS_PASSWD "$image")
        wait_for_startup 'yashandb init success!'
        # The schema owners need no login grants. Tests use SYS on this instance
        # only, including the DBMS_YSTREAM_ADM calls and the warm-up checkpoint.
        # yasql can report SQL errors without failing the process.
        result=$(docker exec -i "$container" bash -c '
            source /home/yashan/.bashrc
            yasql "sys/$SYS_PASSWD@127.0.0.1:1688"
        ' <<SQL
CREATE USER JYNC_SRC IDENTIFIED BY "$password";
CREATE USER JYNC_TGT IDENTIFIED BY "$password";
SELECT LOG_MODE FROM V\$DATABASE;
SELECT 'JYNC_' || 'READY' FROM DUAL
 WHERE (SELECT COUNT(*) FROM DBA_USERS WHERE USERNAME IN ('JYNC_SRC','JYNC_TGT')) = 2;
EXIT
SQL
        )
        echo "${result//"$password"/***}"
        [[ $result == *JYNC_READY* ]] || { echo 'Yashan schema setup failed' >&2; exit 1; }
        address=$(docker port "$container" 1688/tcp)
        export JYNC_YASHAN_IT_URL="jdbc:yasdb://$address/yashandb" JYNC_YASHAN_IT_DATABASE=yashandb
        export JYNC_YASHAN_IT_USER=sys JYNC_YASHAN_IT_PASSWORD="$password"
        export JYNC_YASHAN_IT_SCHEMA=JYNC_SRC JYNC_YASHAN_IT_TARGET_SCHEMA=JYNC_TGT
        unset JYNC_YASHAN_IT_TARGET_URL JYNC_YASHAN_IT_TARGET_USER JYNC_YASHAN_IT_TARGET_PASSWORD
        bash scripts/ci/run-it.sh YashanDbPollingIT 'IncrementalBulkStagingIT#yashanIncrementalStaging' \
            YStreamSavepointContainerIT
        ;;
    *)
        echo "Usage: $0 {kingbase|yashan}" >&2
        exit 2
        ;;
esac
