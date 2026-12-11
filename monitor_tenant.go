package main

import (
	restate "github.com/restatedev/sdk-go"

	"entity-count-verifier/internal/directory"
	"entity-count-verifier/internal/opstore"
	"entity-count-verifier/internal/remediation"
)

// Consecutive mismatches before we queue a reconciliation; still drifting at
// twice this, we alert.
const driftThreshold = 3

type TargetCount struct {
	Entity string `json:"entity"`
	Count  int64  `json:"count"`
}

// MonitorTenant is a Virtual Object keyed by tenant ID. It replaces the
// long-running per-tenant Temporal workflow: state lives in Restate, and each
// handler call is short, so there is no continue-as-new and no signal loop.
type MonitorTenant struct{}

// Start is driven by the tenant-created Kafka event.
func (MonitorTenant) Start(ctx restate.ObjectContext) error {
	restate.Set(ctx, "active", true)
	directory.Register(ctx, "AddTenant", restate.Key(ctx))
	return nil
}

// Stop is driven by the tenant-deleted Kafka event.
func (MonitorTenant) Stop(ctx restate.ObjectContext) error {
	restate.ClearAll(ctx)
	directory.Register(ctx, "RemoveTenant", restate.Key(ctx))
	return nil
}

// TargetCountUpdated replaces the Temporal signal. Calls for one tenant are
// delivered durably and processed one at a time.
func (MonitorTenant) TargetCountUpdated(ctx restate.ObjectContext, target TargetCount) error {
	if active, err := restate.Get[bool](ctx, "active"); err != nil || !active {
		return err
	}

	tenant := restate.Key(ctx)
	log := ctx.Log().With("tenant", tenant, "entity", target.Entity)

	// The operational store is an external call, so its result is journaled too.
	operational, err := restate.Run(ctx, func(rc restate.RunContext) (int64, error) {
		return opstore.Count(rc, tenant, target.Entity)
	}, restate.WithName("operational-count"))
	if err != nil {
		return err
	}

	drift, err := restate.Get[map[string]int](ctx, "drift")
	if err != nil {
		return err
	}
	if drift == nil {
		drift = map[string]int{}
	}

	if operational == target.Count {
		delete(drift, target.Entity)
	} else {
		drift[target.Entity]++
		log.Info("count mismatch",
			"warehouse", target.Count, "operational", operational, "consecutive", drift[target.Entity])
	}

	// Act on drift with durable one-way sends: Restate guarantees delivery, and
	// this tenant doesn't wait for the reconciliation queue or the alert service.
	event := remediation.Drift{Entity: target.Entity, Warehouse: target.Count,
		Operational: operational, Consecutive: drift[target.Entity]}
	switch drift[target.Entity] {
	case driftThreshold:
		restate.ObjectSend(ctx, "Remediation", tenant, "HandleDrift").Send(event)
	case 2 * driftThreshold:
		restate.ObjectSend(ctx, "Remediation", tenant, "HandleAlert").Send(event)
	}

	restate.Set(ctx, "drift", drift)
	return nil
}

// Status replaces the Temporal query. Shared handlers run concurrently with
// the exclusive ones and can only read state.
func (MonitorTenant) Status(ctx restate.ObjectSharedContext) (map[string]int, error) {
	return restate.Get[map[string]int](ctx, "drift")
}
