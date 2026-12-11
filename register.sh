#!/bin/sh
# Registers the service deployment with Restate. This is an operator task, so
# it is the one step that uses the admin API (9070). Starting tenants and cron
# jobs happens afterwards through ingress, in cmd/bootstrap.
set -e
curl -sf --retry 15 --retry-all-errors --retry-delay 1 \
  -H 'content-type: application/json' \
  -d '{"uri": "http://service:9080", "force": true}' \
  http://restate:9070/deployments > /dev/null
echo "deployment registered"
