// Command deadletters shows the events that no consumer could handle, and sends them
// again once the cause is fixed.
//
//	deadletters list     show them
//	deadletters resend   handle them again, then mark them as done
//	deadletters skip     mark them as done without sending them
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/app"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/events"
	"github.com/tushargupta2109/blinkut-flash-sale/internal/httpx"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "deadletters:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) != 1 || (args[0] != "list" && args[0] != "resend" && args[0] != "skip") {
		return fmt.Errorf("use one of: list, resend, skip")
	}
	var env app.Env
	bus := events.Bus{Brokers: strings.Split(env.Required("KAFKA_BROKERS"), ",")}
	catalogURL := env.Required("CATALOG_URL")
	token := env.Required("INTERNAL_TOKEN")
	if env.Err != nil {
		return env.Err
	}
	letters, err := bus.DeadLetters(ctx)
	if err != nil {
		return err
	}
	if len(letters) == 0 {
		fmt.Println("There are no dead letters.")
		return nil
	}
	for _, l := range letters {
		fmt.Printf("%s  %s  key %q\n  error: %s\n  event: %.300s\n", l.At.Format(time.RFC3339), l.Topic, l.Key, l.Error, l.Value)
	}
	switch args[0] {
	case "list":
		fmt.Printf("%d waiting.\n", len(letters))
		return nil
	case "resend":
		sent, rebuild := 0, false
		for _, l := range letters {
			if l.Topic == events.Stock {
				rebuild = true
				continue
			}
			if err := bus.Resend(ctx, l); err != nil {
				return err // nothing is marked, and handling an event twice is safe
			}
			sent++
		}
		if rebuild {
			// See Bus.Resend for why stock events are not sent again.
			if err := httpx.NewClient(catalogURL, token, time.Minute).Do(ctx, "POST", "/internal/rebuild", nil, nil); err != nil {
				return fmt.Errorf("rebuild the catalog: %w", err)
			}
			fmt.Println("Rebuilt the catalog from all stock events.")
		}
		fmt.Printf("Sent %d again.\n", sent)
	}
	if err := bus.FinishDeadLetters(ctx, letters); err != nil {
		return err
	}
	fmt.Printf("%d marked as done.\n", len(letters))
	return nil
}
