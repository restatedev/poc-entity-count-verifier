package main

import (
	restate "github.com/restatedev/sdk-go"
	"google.golang.org/protobuf/types/known/emptypb"

	"entity-count-verifier/api"
	"entity-count-verifier/internal/directory"
	"entity-count-verifier/internal/opstore"
)

// Consecutive mismatches before we queue a reconciliation; still drifting at
// twice this, we alert.
const driftThreshold = 3

// MonitorTenant is a Virtual Object keyed by tenant ID. It replaces the
// long-running per-tenant Temporal workflow: state lives in Restate, and each
// handler call is short, so there is no continue-as-new and no signal loop.
type MonitorTenant struct {
	api.UnimplementedMonitorTenantServer
}

// Start is driven by the tenant-created Kafka event.
func (MonitorTenant) Start(ctx restate.ObjectContext, _ *emptypb.Empty) (*emptypb.Empty, error) {
	restate.Set(ctx, "active", true)
	directory.AddTenant(ctx, restate.Key(ctx))
	return &emptypb.Empty{}, nil
}

// Stop is driven by the tenant-deleted Kafka event.
func (MonitorTenant) Stop(ctx restate.ObjectContext, _ *emptypb.Empty) (*emptypb.Empty, error) {
	restate.ClearAll(ctx)
	directory.RemoveTenant(ctx, restate.Key(ctx))
	return &emptypb.Empty{}, nil
}

// TargetCountUpdated replaces the Temporal signal. Calls for one tenant are
// delivered durably and processed one at a time.
func (MonitorTenant) TargetCountUpdated(ctx restate.ObjectContext, target *api.TargetCount) (*emptypb.Empty, error) {
	if active, err := restate.Get[bool](ctx, "active"); err != nil || !active {
		return &emptypb.Empty{}, err
	}

	tenant := restate.Key(ctx)
	log := ctx.Log().With("tenant", tenant, "entity", target.Entity)

	// The operational store is an external call, so its result is journaled too.
	operational, err := restate.Run(ctx, func(rc restate.RunContext) (int64, error) {
		return opstore.Count(rc, tenant, target.Entity)
	}, restate.WithName("operational-count"))
	if err != nil {
		return nil, err
	}

	drift, err := restate.Get[map[string]int32](ctx, "drift")
	if err != nil {
		return nil, err
	}
	if drift == nil {
		drift = map[string]int32{}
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
	event := &api.Drift{Entity: target.Entity, Warehouse: target.Count,
		Operational: operational, Consecutive: drift[target.Entity]}
	remediation := api.NewRemediationClient(ctx, tenant)
	switch drift[target.Entity] {
	case driftThreshold:
		remediation.HandleDrift().Send(event)
	case 2 * driftThreshold:
		remediation.HandleAlert().Send(event)
	}

	restate.Set(ctx, "drift", drift)
	return &emptypb.Empty{}, nil
}

// Status replaces the Temporal query. Shared handlers run concurrently with
// the exclusive ones and can only read state.
func (MonitorTenant) Status(ctx restate.ObjectSharedContext, _ *emptypb.Empty) (*api.DriftStatus, error) {
	drift, err := restate.Get[map[string]int32](ctx, "drift")
	if err != nil {
		return nil, err
	}
	return &api.DriftStatus{Consecutive: drift}, nil
}
