package api

import (
	"errors"

	routerService "github.com/xtls/xray-core/app/router/command"
	"github.com/xtls/xray-core/main/commands/base"
)

var cmdBalancerOverride = &base.Command{
	CustomFlags: true,
	UsageLine:   "{{.Exec}} api bo [--server=127.0.0.1:8080] <-b balancer> outboundTag <-r>",
	Short:       "Override balancer",
	Long: `
Override the selection target of a balancer.

> Ensure that the "RoutingService" is properly configured under "config.api.services" in the server configuration.

Once the balancer's selection is overridden:

- The balancer's selection result will always be outboundTag

Arguments:

	-s, -server <server:port>
		The API server address. Default 127.0.0.1:8080

	-t, -timeout <seconds>
		Timeout in seconds for calling API. Default 3

	-r, -remove
		Remove the existing override.

Example:

    {{.Exec}} {{.LongName}} --server=127.0.0.1:8080 -b balancer tag
    {{.Exec}} {{.LongName}} --server=127.0.0.1:8080 -b balancer -r
`,
	Run: executeBalancerOverride,
}

func executeBalancerOverride(cmd *base.Command, args []string) {
	setSharedFlags(cmd)
	r, err := parseBalancerOverride(cmd, args)
	if err != nil {
		base.Fatalf("%s", err)
	}

	conn, ctx, close := dialAPIServer()
	defer close()

	client := routerService.NewRoutingServiceClient(conn)
	if _, err := client.OverrideBalancerTarget(ctx, r); err != nil {
		base.Fatalf("failed to override balancer: %s", err)
	}
}

func parseBalancerOverride(cmd *base.Command, args []string) (*routerService.OverrideBalancerTargetRequest, error) {
	var (
		balancer string
		remove   bool
	)
	cmd.Flag.StringVar(&balancer, "b", "", "")
	cmd.Flag.StringVar(&balancer, "balancer", "", "")
	cmd.Flag.BoolVar(&remove, "r", false, "")
	cmd.Flag.BoolVar(&remove, "remove", false, "")
	if err := cmd.Flag.Parse(args); err != nil {
		return nil, err
	}
	if balancer == "" {
		return nil, errors.New("balancer tag not specified")
	}
	if remove && cmd.Flag.NArg() != 0 {
		return nil, errors.New("remove does not accept an outbound tag")
	}
	if !remove && (cmd.Flag.NArg() != 1 || cmd.Flag.Arg(0) == "") {
		return nil, errors.New("expected exactly one non-empty outbound tag")
	}
	return &routerService.OverrideBalancerTargetRequest{
		BalancerTag: balancer,
		Target:      cmd.Flag.Arg(0),
	}, nil
}
