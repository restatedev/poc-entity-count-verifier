package remediation

import (
	"log/slog"

	restate "github.com/restatedev/sdk-go"
	"google.golang.org/protobuf/types/known/emptypb"

	"entity-count-verifier/api"
)

// Remediation mocks the reconciliation job queue and the alert service. Keyed by tenant.
type Remediation struct {
	api.UnimplementedRemediationServer
}

func (Remediation) HandleDrift(ctx restate.ObjectContext, d *api.Drift) (*emptypb.Empty, error) {
	logFor(ctx, d).Warn("mock: reconciliation job queued")
	return &emptypb.Empty{}, bump(ctx, "drift", d.Entity)
}

func (Remediation) HandleAlert(ctx restate.ObjectContext, d *api.Drift) (*emptypb.Empty, error) {
	logFor(ctx, d).Error("mock: alert sent to the alert service")
	return &emptypb.Empty{}, bump(ctx, "alert", d.Entity)
}

func (Remediation) Counts(ctx restate.ObjectSharedContext, _ *emptypb.Empty) (*api.RemediationCounts, error) {
	drift, err := restate.Get[map[string]int32](ctx, "drift")
	if err != nil {
		return nil, err
	}
	alert, err := restate.Get[map[string]int32](ctx, "alert")
	if err != nil {
		return nil, err
	}
	return &api.RemediationCounts{Drift: drift, Alert: alert}, nil
}

func bump(ctx restate.ObjectContext, kind, entity string) error {
	m, err := restate.Get[map[string]int32](ctx, kind)
	if err != nil {
		return err
	}
	if m == nil {
		m = map[string]int32{}
	}
	m[entity]++
	restate.Set(ctx, kind, m)
	return nil
}

func logFor(ctx restate.ObjectContext, d *api.Drift) *slog.Logger {
	return ctx.Log().With("tenant", restate.Key(ctx), "entity", d.Entity,
		"warehouse", d.Warehouse, "operational", d.Operational, "consecutive", d.Consecutive)
}
