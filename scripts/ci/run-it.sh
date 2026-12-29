#!/usr/bin/env bash
# Each selector gets a fresh JVM and its own Surefire report. Run all selectors
# even if one fails, but never count a disabled or aborted IT as coverage.
set -euo pipefail
cd "$(dirname "$0")/../.."
if (( $# == 0 )); then echo "Usage: $0 ClassIT[#method] ..." >&2; exit 2; fi

log=$(mktemp)
trap 'rm -f "$log"' EXIT
failed=0
for selector in "$@"; do
    [[ $selector =~ ^[A-Za-z0-9_]+IT(#[A-Za-z0-9_]+)?$ ]] || exit 2
    echo "RUN $selector"
    class=${selector%%#*}
    rm -f target/surefire-reports/TEST-*."$class".xml
    if ! "${MVN:-mvn}" -B -ntp -q test "-Dapi.version=${DOCKER_API_VERSION:-1.44}" \
            "-Dtest=$selector" 2>&1 | tee "$log"; then
        failed=1
    fi
    if grep -q 'Surefire is going to kill self fork JVM' "$log"; then
        echo "Surefire shutdown timed out for $selector" >&2
        failed=1
    fi
    if ! python3 - "$selector" target/surefire-reports/TEST-*."$class".xml <<'PY'
import os
from pathlib import Path
import sys
import xml.etree.ElementTree as ET

selector = sys.argv[1]
if len(sys.argv) != 3 or not Path(sys.argv[2]).is_file():
    sys.exit(f"Expected one fresh Surefire report for {selector}")
suite = ET.parse(sys.argv[2]).getroot()
counts = {k: int(suite.attrib[k]) for k in ("tests", "failures", "errors", "skipped")}
result = selector + " " + " ".join(f"{k}={v}" for k, v in counts.items())
print("RESULT", result)
if "GITHUB_STEP_SUMMARY" in os.environ:
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as out:
        print(f"- `{result}`", file=out)
if counts["tests"] == 0 or counts["failures"] or counts["errors"] or counts["skipped"]:
    sys.exit(1)
PY
    then
        failed=1
    fi
done
exit "$failed"
