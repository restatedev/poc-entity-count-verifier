package main

import (
	restate "github.com/restatedev/sdk-go"
	"google.golang.org/protobuf/types/known/emptypb"

	"entity-count-verifier/api"
	"entity-count-verifier/internal/warehouse"
)

// CountTarget is a Virtual Object keyed by entity type (user, role, account).
// A CronJob calls Count on a schedule; being keyed per entity type means two
// counts for the same type never overlap.
type CountTarget struct {
	api.UnimplementedCountTargetServer
}

// Count runs one batch count and pushes the per-tenant results to MonitorTenant.
func (CountTarget) Count(ctx restate.ObjectContext, _ *emptypb.Empty) (*emptypb.Empty, error) {
	entity := restate.Key(ctx)

	// One batched query for every tenant. The result is journaled, so a retry
	// after a crash re-sends the same counts instead of querying the warehouse again.
	counts, err := restate.Run(ctx, func(rc restate.RunContext) ([]warehouse.TenantCount, error) {
		return warehouse.CountByTenant(rc, entity)
	}, restate.WithName("warehouse-count"))
	if err != nil {
		return nil, err
	}

	// Fan out: one durable one-way send per tenant.
	for _, c := range counts {
		api.NewMonitorTenantClient(ctx, c.Tenant).TargetCountUpdated().
			Send(&api.TargetCount{Entity: entity, Count: c.Count})
	}
	return &emptypb.Empty{}, nil
}
