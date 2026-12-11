package main

import (
	"context"
	"log"

	restate "github.com/restatedev/sdk-go"
	"github.com/restatedev/sdk-go/server"

	"entity-count-verifier/internal/directory"
	"entity-count-verifier/internal/remediation"
	"entity-count-verifier/internal/utils"
)

func main() {
	if err := server.NewRestate().
		Bind(restate.Reflect(utils.CronJob{})).
		Bind(restate.Reflect(CountTarget{})).
		Bind(restate.Reflect(MonitorTenant{})).
		Bind(restate.Reflect(remediation.Remediation{})).
		Bind(restate.Reflect(directory.Directory{})).
		Start(context.Background(), ":9080"); err != nil {
		log.Fatal(err)
	}
}
