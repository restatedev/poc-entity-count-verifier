// Package directory keeps track of which tenants are monitored and which cron
// jobs exist. Restate's ingress can call a handler on a key you already know,
// but it cannot list keys; that takes the admin API, which is for operators,
// not applications. So the objects register themselves here, and readers such
// as the dashboard ask Directory first, then call each object's own read handler.
//
// Each entry is its own state key ("tenant/<id>", "job/<name>"), never one key
// holding a list: adding or removing an entry is a single Set or Clear, with no
// read-modify-write of a value that grows with the number of entries.
package directory

import (
	"slices"
	"strings"

	restate "github.com/restatedev/sdk-go"
)

const (
	// Service and Key name the one Directory object.
	Service = "Directory"
	Key     = "all"

	tenantPrefix = "tenant/"
	jobPrefix    = "job/"
)

type Listing struct {
	Tenants []string `json:"tenants"`
	Jobs    []string `json:"jobs"`
}

type Directory struct{}

func (Directory) AddTenant(ctx restate.ObjectContext, tenant string) error {
	restate.Set(ctx, tenantPrefix+tenant, true)
	return nil
}

func (Directory) RemoveTenant(ctx restate.ObjectContext, tenant string) error {
	restate.Clear(ctx, tenantPrefix+tenant)
	return nil
}

func (Directory) AddJob(ctx restate.ObjectContext, job string) error {
	restate.Set(ctx, jobPrefix+job, true)
	return nil
}

func (Directory) RemoveJob(ctx restate.ObjectContext, job string) error {
	restate.Clear(ctx, jobPrefix+job)
	return nil
}

// List is a shared handler, so it never waits behind registrations. It lists
// the object's state keys and groups them by prefix.
func (Directory) List(ctx restate.ObjectSharedContext) (Listing, error) {
	keys, err := restate.Keys(ctx)
	if err != nil {
		return Listing{}, err
	}
	out := Listing{Tenants: []string{}, Jobs: []string{}}
	for _, k := range keys {
		if t, ok := strings.CutPrefix(k, tenantPrefix); ok {
			out.Tenants = append(out.Tenants, t)
		} else if j, ok := strings.CutPrefix(k, jobPrefix); ok {
			out.Jobs = append(out.Jobs, j)
		}
	}
	slices.Sort(out.Tenants)
	slices.Sort(out.Jobs)
	return out, nil
}

// Register sends a durable one-way registration from another handler, e.g.
// Register(ctx, "AddTenant", tenant). The caller doesn't wait for it.
func Register(ctx restate.ObjectContext, handler, name string) {
	restate.ObjectSend(ctx, Service, Key, handler).Send(name)
}
