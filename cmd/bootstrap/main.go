// Command bootstrap starts the demo through Restate's ingress with the
// generated typed clients: it starts monitoring for each tenant and creates one
// cron job per entity type. Both calls are idempotent, so it runs on every boot.
// Registering the deployment is an admin task and happens before this, in register.sh.
package main

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/restatedev/sdk-go/ingress"
	"google.golang.org/protobuf/types/known/emptypb"

	"entity-count-verifier/api"
)

var (
	tenants  = []string{"tenant-a", "tenant-b"}
	entities = []string{"user", "role", "account"}
)

// ~every 30 minutes in production ("*/30 * * * *"); every 15s here so the demo moves.
const cronExpression = "*/15 * * * * *"

func main() {
	url := os.Getenv("RESTATE_INGRESS_URL")
	if url == "" {
		url = "http://localhost:8080"
	}
	c := ingress.NewClient(url)

	for _, t := range tenants {
		retry("start "+t, func(ctx context.Context) error {
			_, err := api.NewMonitorTenantIngressClient(c, t).Start().Request(ctx, &emptypb.Empty{})
			return err
		})
	}
	for _, e := range entities {
		job := "count-" + e
		retry("initiate "+job, func(ctx context.Context) error {
			_, err := api.NewCronJobIngressClient(c, job).Initiate().Request(ctx, &api.JobRequest{
				CronExpression: cronExpression,
				Target:         &api.JobRequest_CountTarget{CountTarget: &api.CountTargetJob{Entity: e}},
			})
			return err
		})
	}
	log.Print("bootstrap done")
}

// retry covers the moment right after registration, before ingress has the
// new deployment.
func retry(what string, f func(context.Context) error) {
	var err error
	for range 15 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = f(ctx)
		cancel()
		if err == nil {
			return
		}
		time.Sleep(time.Second)
	}
	log.Fatalf("%s: %v", what, err)
}
