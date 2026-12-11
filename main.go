// Services are defined in proto/verifier.proto; the typed clients and server
// bindings in ./api are generated from it.
//
//go:generate sh proto/generate.sh
package main

import (
	"context"
	"log"

	"github.com/restatedev/sdk-go/server"

	"entity-count-verifier/api"
	"entity-count-verifier/internal/directory"
	"entity-count-verifier/internal/remediation"
	"entity-count-verifier/internal/utils"
)

func main() {
	if err := server.NewRestate().
		Bind(api.NewCronJobServer(utils.CronJob{})).
		Bind(api.NewCountTargetServer(CountTarget{})).
		Bind(api.NewMonitorTenantServer(MonitorTenant{})).
		Bind(api.NewRemediationServer(remediation.Remediation{})).
		Bind(api.NewDirectoryServer(directory.Directory{})).
		Start(context.Background(), ":9080"); err != nil {
		log.Fatal(err)
	}
}
