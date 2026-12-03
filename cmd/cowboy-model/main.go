// Command cowboy-model is a back-of-envelope model of a Cowboy cell: give it the traffic and the topology, and it prints what each
// component carries: object-store requests and objects, Raft traffic per shard, polls, disk and memory at the peak. It runs
// nothing of Cowboy; it is arithmetic over the design (DESIGN.md) with the shape of the traffic taken from a production cell.
//
//	go run ./cmd/cowboy-model            the "prod" profile
//	go run ./cmd/cowboy-model B          a named profile (prod, A, B, C)
//	go run ./cmd/cowboy-model compare    the headline numbers of every profile side by side
//	go run ./cmd/cowboy-model sweep flush-max-age [profile]   one thing changed at a time (the sweeps are in sweep.go)
//
// There are no flags: edit the profiles in inputs.go and the constants in constants.go, and run again.
package main

import (
	"fmt"
	"os"
	"strings"
)

func main() {
	arg := "prod"
	if len(os.Args) > 1 {
		arg = os.Args[1]
	}
	if arg == "compare" {
		Compare(os.Stdout)
		return
	}
	if arg == "sweep" {
		runSweep(os.Args[2:])
		return
	}
	in, ok := profiles[arg]
	if !ok {
		fmt.Fprintf(os.Stderr, "unknown profile %q; the profiles are %s, and compare\n", arg, strings.Join(profileOrder, ", "))
		os.Exit(2)
	}
	Report(os.Stdout, Run(in))
}

func runSweep(args []string) {
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "sweeps:")
		for _, s := range sweeps {
			fmt.Fprintf(os.Stderr, "  %-16s %s\n", s.name, s.about)
		}
		os.Exit(2)
	}
	sw, ok := findSweep(args[0])
	if !ok {
		fmt.Fprintf(os.Stderr, "unknown sweep %q\n", args[0])
		os.Exit(2)
	}
	name := "prod"
	if len(args) > 1 {
		name = args[1]
	}
	in, ok := profiles[name]
	if !ok {
		fmt.Fprintf(os.Stderr, "unknown profile %q; the profiles are %s\n", name, strings.Join(profileOrder, ", "))
		os.Exit(2)
	}
	Sweep(os.Stdout, sw, in)
}
