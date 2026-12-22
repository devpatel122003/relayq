// Command relayq runs the RelayQ API, workers, demo and benchmark.
// See README.md and `relayq help`.
package main

import (
	"os"

	"github.com/devpatel122003/relayq/internal/cli"
)

func main() { os.Exit(cli.Main(os.Args[1:])) }
