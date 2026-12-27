#!/usr/bin/env bash
# Load tests NFR-01 to NFR-04 against a running stack. They run one after
# another, because each would distort the others' measurements.
# SCALE=100 make load   uses fewer containers for NFR-04.
set -euo pipefail
cd "$(dirname "$0")/../.."
set -a; . ./.env; set +a
docker image inspect nginx:1.27-alpine >/dev/null 2>&1 || docker pull -q nginx:1.27-alpine
failed=0
echo "== NFR-01 reads";   bin/k6 run --quiet --no-usage-report test/load/reads.js || failed=1
echo "== NFR-02 creates"; bin/k6 run --quiet --no-usage-report test/load/creates.js || failed=1
echo "== NFR-03 concurrent creates and NFR-04 scale"
SCALE=${SCALE:-500} go test -tags=e2e -count=1 -timeout=25m -v -run 'NFR_03|NFR_04' ./test/e2e || failed=1
exit $failed
