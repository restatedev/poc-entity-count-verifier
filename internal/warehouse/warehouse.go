package warehouse

import (
	"context"
	"math/rand/v2"
	"slices"
	"strings"

	"entity-count-verifier/internal/mockdata"
)

type TenantCount struct {
	Tenant string `json:"tenant"`
	Count  int64  `json:"count"`
}

// CountByTenant stands in for:
// SELECT tenant_id, COUNT(*) FROM <entity> GROUP BY tenant_id ORDER BY tenant_id
func CountByTenant(_ context.Context, entity string) ([]TenantCount, error) {
	data, err := mockdata.Load()
	if err != nil {
		return nil, err
	}
	var out []TenantCount
	for tenant, entities := range data {
		e, ok := entities[entity]
		if !ok {
			continue
		}
		n := e.Count + e.Offset
		if rand.Float64() < e.Lag {
			n -= 1 + rand.Int64N(5)
		}
		out = append(out, TenantCount{tenant, n})
	}
	slices.SortFunc(out, func(a, b TenantCount) int { return strings.Compare(a.Tenant, b.Tenant) })
	return out, nil
}
