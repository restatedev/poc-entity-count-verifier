#!/bin/sh
set -e
ADMIN=http://restate:9070
INGRESS=http://restate:8080

curl -sf --retry 15 --retry-all-errors --retry-delay 1 \
  -H 'content-type: application/json' \
  -d '{"uri": "http://service:9080", "force": true}' \
  $ADMIN/deployments > /dev/null

for tenant in tenant-a tenant-b; do
  curl -sf -X POST $INGRESS/MonitorTenant/$tenant/Start
done

# ~every 30 minutes in production ("*/30 * * * *"); every 15s here so the demo moves.
for entity in user role account; do
  curl -sf -H 'content-type: application/json' \
    -d "{\"cronExpression\": \"*/15 * * * * *\", \"service\": \"CountTarget\", \"key\": \"$entity\", \"handler\": \"Count\"}" \
    $INGRESS/CronJob/count-$entity/Initiate > /dev/null
done

echo "bootstrap done"
