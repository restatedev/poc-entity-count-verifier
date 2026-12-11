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
	"google.golang.org/protobuf/types/known/emptypb"

	"entity-count-verifier/api"
)

// Key is the one Directory object's key.
const Key = "all"

const (
	tenantPrefix = "tenant/"
	jobPrefix    = "job/"
)

type Directory struct {
	api.UnimplementedDirectoryServer
}

func (Directory) AddTenant(ctx restate.ObjectContext, req *api.TenantRef) (*emptypb.Empty, error) {
	restate.Set(ctx, tenantPrefix+req.Tenant, true)
	return &emptypb.Empty{}, nil
}

func (Directory) RemoveTenant(ctx restate.ObjectContext, req *api.TenantRef) (*emptypb.Empty, error) {
	restate.Clear(ctx, tenantPrefix+req.Tenant)
	return &emptypb.Empty{}, nil
}

func (Directory) AddJob(ctx restate.ObjectContext, req *api.JobRef) (*emptypb.Empty, error) {
	restate.Set(ctx, jobPrefix+req.Job, true)
	return &emptypb.Empty{}, nil
}

func (Directory) RemoveJob(ctx restate.ObjectContext, req *api.JobRef) (*emptypb.Empty, error) {
	restate.Clear(ctx, jobPrefix+req.Job)
	return &emptypb.Empty{}, nil
}

// List is a shared handler, so it never waits behind registrations. It lists
// the object's state keys and groups them by prefix.
func (Directory) List(ctx restate.ObjectSharedContext, _ *emptypb.Empty) (*api.Listing, error) {
	keys, err := restate.Keys(ctx)
	if err != nil {
		return nil, err
	}
	out := &api.Listing{}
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

// Registration helpers: durable one-way sends through the generated client.
// The caller doesn't wait for them.

func AddTenant(ctx restate.Context, tenant string) {
	api.NewDirectoryClient(ctx, Key).AddTenant().Send(&api.TenantRef{Tenant: tenant})
}

func RemoveTenant(ctx restate.Context, tenant string) {
	api.NewDirectoryClient(ctx, Key).RemoveTenant().Send(&api.TenantRef{Tenant: tenant})
}

func AddJob(ctx restate.Context, job string) {
	api.NewDirectoryClient(ctx, Key).AddJob().Send(&api.JobRef{Job: job})
}

func RemoveJob(ctx restate.Context, job string) {
	api.NewDirectoryClient(ctx, Key).RemoveJob().Send(&api.JobRef{Job: job})
}
