package remediation

import (
	"log/slog"

	restate "github.com/restatedev/sdk-go"
)

type Drift struct {
	Entity      string `json:"entity"`
	Warehouse   int64  `json:"warehouse"`
	Operational int64  `json:"operational"`
	Consecutive int    `json:"consecutive"`
}

// Counts is entity -> number of events, per kind.
type Counts struct {
	Drift map[string]int `json:"drift"`
	Alert map[string]int `json:"alert"`
}

// Remediation mocks the reconciliation job queue and the alert service. Keyed by tenant.
type Remediation struct{}

func (Remediation) HandleDrift(ctx restate.ObjectContext, d Drift) error {
	logFor(ctx, d).Warn("mock: reconciliation job queued")
	return bump(ctx, "drift", d.Entity)
}

func (Remediation) HandleAlert(ctx restate.ObjectContext, d Drift) error {
	logFor(ctx, d).Error("mock: alert sent to the alert service")
	return bump(ctx, "alert", d.Entity)
}

func (Remediation) Counts(ctx restate.ObjectSharedContext) (Counts, error) {
	drift, err := restate.Get[map[string]int](ctx, "drift")
	if err != nil {
		return Counts{}, err
	}
	alert, err := restate.Get[map[string]int](ctx, "alert")
	return Counts{Drift: drift, Alert: alert}, err
}

func bump(ctx restate.ObjectContext, kind, entity string) error {
	m, err := restate.Get[map[string]int](ctx, kind)
	if err != nil {
		return err
	}
	if m == nil {
		m = map[string]int{}
	}
	m[entity]++
	restate.Set(ctx, kind, m)
	return nil
}

func logFor(ctx restate.ObjectContext, d Drift) *slog.Logger {
	return ctx.Log().With("tenant", restate.Key(ctx), "entity", d.Entity,
		"warehouse", d.Warehouse, "operational", d.Operational, "consecutive", d.Consecutive)
}
