#!/bin/sh
# One database and one role per service. A role can connect only to its own
# database, so "no service reads another's tables" is enforced, not just agreed.
set -eu
create() {
  psql -v ON_ERROR_STOP=1 -v db="$1" -v pw="$2" -U "$POSTGRES_USER" -d postgres <<'SQL'
CREATE ROLE :"db" LOGIN PASSWORD :'pw';
CREATE DATABASE :"db" OWNER :"db";
REVOKE CONNECT ON DATABASE :"db" FROM PUBLIC;
SQL
}
create users "$USERS_DB_PASSWORD"
create orchestrator "$ORCHESTRATOR_DB_PASSWORD"
create containers "$CONTAINERS_DB_PASSWORD"
create monitor "$MONITOR_DB_PASSWORD"
