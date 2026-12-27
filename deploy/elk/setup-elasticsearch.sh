#!/bin/bash
# Runs once per `make up`, before the first log line is indexed.
set -euo pipefail
put() { curl -fsS -X PUT "http://elasticsearch:9200/$1" -H 'Content-Type: application/json' -d "$2"; echo; }

put _ilm/policy/cms-logs '{"policy": {"phases": {
  "hot": {"actions": {}},
  "delete": {"min_age": "14d", "actions": {"delete": {}}}}}}'

# IDs and levels are keywords, so a search by saga_id is exact.
put _index_template/cms-logs '{"index_patterns": ["cms-logs-*"], "template": {
  "settings": {"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "1s", "index.mapping.ignore_malformed": true, "index.lifecycle.name": "cms-logs"},
  "mappings": {
    "dynamic_templates": [{"strings": {"match_mapping_type": "string", "mapping": {"type": "keyword", "ignore_above": 8191}}}],
    "properties": {"@timestamp": {"type": "date"}, "msg": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}},
      "error": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}}}}}'
