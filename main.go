package main

import (
	"context"

	"github.com/redpanda-data/benthos/v4/public/service"

	// Import full suite of FOSS connect plugins.
	_ "github.com/redpanda-data/connect/public/bundle/free/v4"

	// TwinCAT Analytics decode processor.
	_ "github.com/siyka-au/twincat-analytics-redpanda-connect-plugin/processor"
)

func main() {
	service.RunCLI(context.Background())
}
