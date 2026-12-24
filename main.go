// Command tracova-agent measures a server, its containers and what runs in
// them, and sends the numbers to Tracova. It packages the OpenTelemetry
// Collector: this program turns a few environment variables into the
// Collector's configuration and says what it does.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
)

var version = "dev" // set by the release

func main() {
	if len(os.Args) > 1 && strings.TrimLeft(os.Args[1], "-") == "version" {
		fmt.Println("tracova-agent", version)
		return
	}
	if err := run(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "tracova-agent:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	s, err := load(system())
	if err != nil {
		return err
	}
	fmt.Printf("Tracova agent %s, sending to %s every %s as environment %q\n", version, s.URL, s.Interval, s.Environment)
	if s.DockerHost != "" {
		if err := awaitDocker(ctx, s.DockerHost, 30*time.Second); err != nil {
			s.DockerGone = err.Error()
		}
	}
	list := sources(s)
	if !describe(list) {
		return errors.New("nothing to measure: turn on at least one of the sources above")
	}
	switch err := knock(ctx, s); {
	case errors.Is(err, errRefused):
		return err
	case err != nil: // it may come back; the Collector keeps trying
		fmt.Println("Tracova can't be reached right now, still trying:", err)
	default:
		fmt.Println("Tracova accepted the key")
	}
	c, err := collector(config(s, list))
	if err != nil {
		return err
	}
	return c.Run(ctx)
}

// describe prints one line per source and reports whether any runs.
func describe(list []source) (any bool) {
	for _, src := range list {
		if src.off != "" {
			fmt.Printf("  off  %-14s %s\n", src.name, src.off)
			continue
		}
		any = true
		fmt.Printf("  on   %-14s %s\n", src.name, src.note)
	}
	return any
}
