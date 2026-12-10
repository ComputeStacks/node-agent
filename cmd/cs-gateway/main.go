// Command cs-gateway is the fleet gateway: it terminates node agent
// connections and holds the online intermediate CAs. It also carries the
// offline CA ceremony tooling ("cs-gateway ca ...").
package main

import (
	"fmt"
	"io"
	"os"
	"sort"
)

// commands maps a subcommand name to its entry point. Files in this package
// register their subcommand from init(). An entry point gets the arguments
// after the subcommand name and returns the process exit code.
var commands = map[string]func(args []string) int{}

var (
	stdout io.Writer = os.Stdout
	stderr io.Writer = os.Stderr
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		usage(stderr)
		if len(args) == 0 {
			return 2
		}
		return 0
	}
	cmd, ok := commands[args[0]]
	if !ok {
		fmt.Fprintf(stderr, "cs-gateway: unknown command %q\n\n", args[0])
		usage(stderr)
		return 2
	}
	return cmd(args[1:])
}

func usage(w io.Writer) {
	names := make([]string, 0, len(commands))
	for n := range commands {
		names = append(names, n)
	}
	sort.Strings(names)
	fmt.Fprintln(w, "usage: cs-gateway <command> [args]")
	fmt.Fprintln(w, "\ncommands:")
	for _, n := range names {
		fmt.Fprintf(w, "  %s\n", n)
	}
}
