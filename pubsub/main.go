package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/nats-io/nats.go"
)

func main() {
	if err := run(context.Background(), os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: nats-playground <publish|subscribe> [flags]")
	}

	switch args[0] {
	case "publish":
		return publishCommand(args[1:])
	case "subscribe":
		return subscribeCommand(ctx, args[1:])
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func publishCommand(args []string) error {
	flags := flag.NewFlagSet("publish", flag.ContinueOnError)
	url := flags.String("url", envOrDefault("NATS_URL", nats.DefaultURL), "NATS server URL to publish to")
	subject := flags.String("subject", "demo.events", "subject to publish messages on")
	message := flags.String("message", "hello from nats-playground", "message body to publish")
	if err := flags.Parse(args); err != nil {
		return err
	}

	conn, err := nats.Connect(*url)
	if err != nil {
		return err
	}
	defer conn.Close()

	if err := conn.Publish(*subject, []byte(*message)); err != nil {
		return err
	}

	return conn.Flush()
}

func subscribeCommand(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("subscribe", flag.ContinueOnError)
	url := flags.String("url", envOrDefault("NATS_URL", nats.DefaultURL), "NATS server URL to subscribe to")
	subject := flags.String("subject", "demo.events", "subject to listen on")
	if err := flags.Parse(args); err != nil {
		return err
	}

	conn, err := nats.Connect(*url)
	if err != nil {
		return err
	}
	defer conn.Close()

	messages := make(chan *nats.Msg, 8)
	subscription, err := conn.ChanSubscribe(*subject, messages)
	if err != nil {
		return err
	}
	defer subscription.Unsubscribe()

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	fmt.Printf("listening on %s at %s\n", *subject, *url)
	for {
		select {
		case <-ctx.Done():
			return nil
		case msg := <-messages:
			if msg == nil {
				continue
			}
			fmt.Printf("%s: %s\n", msg.Subject, strings.TrimSpace(string(msg.Data)))
		}
	}
}

func envOrDefault(name, fallback string) string {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback
	}
	return value
}
