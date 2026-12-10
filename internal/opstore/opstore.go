package opstore

import (
	"context"

	"entity-count-verifier/internal/mockdata"
)

// Count stands in for the operational store's HTTP count API.
func Count(_ context.Context, tenant, entity string) (int64, error) {
	data, err := mockdata.Load()
	if err != nil {
		return 0, err
	}
	return data[tenant][entity].Count, nil
}
