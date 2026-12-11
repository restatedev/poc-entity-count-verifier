# Entity count verifier on Restate

Detects drift between the operational store's and the warehouse's counts for a set of entity types (`user`, `role`, `account`), per tenant. On a schedule, one batched warehouse query counts each entity type for every tenant. Each tenant compares those counts with the operational store, and after enough mismatches in a row it queues a reconciliation, then raises an alert. The warehouse, operational store, reconciliation queue and alerting are all mocks from static data.

The core files to focus on are:

  * `count_target.go`
    * shows how a `SELECT COUNT(entity_type) GROUP BY tenant_id` type query would live
  * `monitor_tenant.go`
    * shows how a "tenant monitor" would live, which responds to seeing updated counts and generally detects and acts on drifts between the operational versus warehouse counts

## Running
```sh
docker compose up --build
```
Dashboard to visualize drift events and reconciliations: http://localhost:8090

## Full Details

- `CronJob` (keyed by job name): the [Restate cron pattern](https://docs.restate.dev/guides/cron); calls a handler on a cron expression.
- `CountTarget` (keyed by entity type): on each cron run, batch-count per tenant and send each tenant its count.
- `MonitorTenant` (keyed by tenant): compare against the operational count, track consecutive mismatches, reconcile at 3, alert at 6.
- `Directory` (one object, key `all`): the list of monitored tenants and cron jobs. `MonitorTenant.Start`/`Stop` and `CronJob.Initiate`/`Cancel` register with it, so a client can find every object through ingress without listing keys through the admin API.

Mock counts for both the warehouse and the operational store come from `internal/mockdata/counts.yaml`. It is mounted into the container and re-read on every call, so you can edit it while the demo runs. tenant-b/user drifts persistently (the warehouse is 3 short), and `account` sometimes lags by a few rows, so it drifts briefly and then recovers.

`bootstrap` registers the service and starts tenant-a, tenant-b, and one cron job per entity type (`count-user`, `count-role`, `count-account`). Within ~30s the `service` logs show a reconciliation for tenant-b, and ~45s later an alert.

```sh
curl localhost:8080/Directory/all/List                # monitored tenants and cron jobs
curl localhost:8080/MonitorTenant/tenant-b/Status     # consecutive drift per entity
curl localhost:8080/Remediation/tenant-b/Counts      # mock reconciliations / alerts so far
curl -X POST localhost:8080/MonitorTenant/tenant-b/Stop
curl localhost:8080/CronJob/count-user/GetInfo           # next run
curl -X POST localhost:8080/CronJob/count-user/Cancel
```

Dashboard: http://localhost:8090 (`internal/dashboard`). It is read-only and uses only Restate's ingress, as any application should; the admin API (9070) is left to operators. Once a second it calls `Directory/all/List`, then each object's shared read handler (`CronJob/<job>/GetInfo`, `MonitorTenant/<tenant>/Status`, `Remediation/<tenant>/Counts`), turns the changes into events, and streams them to the page. It shows headline counts, the cron jobs with a countdown to the next run, a timeline of out-of-sync tenant/entity pairs with event lanes, each tenant's per-entity status, and a filterable event feed. Invocations that Restate is retrying are operator information and aren't shown; see them in the Restate UI.

Restate UI: http://localhost:9070
