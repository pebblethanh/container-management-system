#!/usr/bin/env bash
# Coverage gate for the packages that hold business logic (NFR-12).
set -euo pipefail
min=$1
mapfile -t packages < <(go list ./internal/... | grep -E '/(domain|app)$')
go test -coverprofile=coverage.out "${packages[@]}" >/dev/null
go tool cover -func=coverage.out | awk -v min="$min" '
  /^total:/ { sub("%", "", $3); printf "domain + app coverage: %s%% (minimum %s%%)\n", $3, min; exit ($3 + 0 < min) }'
