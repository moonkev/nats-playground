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
	"time"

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
		return errors.New("usage: requestreply <request|asyncrequest|reply> [flags]")
	}

	switch args[0] {
	case "request":
		return requestCommand(args[1:])
	case "asyncrequest":
		return asyncRequestCommand(args[1:])
	case "reply":
		return replyCommand(ctx, args[1:])
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func requestCommand(args []string) error {
	flags := flag.NewFlagSet("request", flag.ContinueOnError)
	url := flags.String("url", envOrDefault("NATS_URL", nats.DefaultURL), "NATS server URL to send requests to")
	subject := flags.String("subject", "demo.requests", "request subject responders listen on")
	message := flags.String("message", "ping", "request payload to send")
	count := flags.Int("count", 100, "number of request/reply exchanges to perform")
	timeout := flags.Duration("timeout", 2*time.Second, "maximum time to wait for each reply")
	if err := flags.Parse(args); err != nil {
		return err
	}

	conn, err := nats.Connect(*url)
	if err != nil {
		return err
	}
	defer conn.Close()

	msg := &nats.Msg{}
	for i := 0; i < *count; i++ {
		msg, err = conn.Request(*subject, []byte(*message), *timeout)
		if err != nil {
			return err
		}
	}
	if err != nil {
		return err
	}

	fmt.Printf("final reply: %s\n", strings.TrimSpace(string(msg.Data)))
	return nil
}

func asyncRequestCommand(args []string) error {
	flags := flag.NewFlagSet("asyncrequest", flag.ContinueOnError)
	url := flags.String("url", envOrDefault("NATS_URL", nats.DefaultURL), "NATS server URL to send requests to")
	subject := flags.String("subject", "demo.requests", "request subject responders listen on")
	message := flags.String("message", "ping", "request payload to send")
	count := flags.Int("count", 100, "number of requests to send before collecting replies")
	timeout := flags.Duration("timeout", 2*time.Second, "maximum time to wait for all replies")
	if err := flags.Parse(args); err != nil {
		return err
	}

	if *count <= 0 {
		return errors.New("count must be greater than zero")
	}

	conn, err := nats.Connect(*url)
	if err != nil {
		return err
	}
	defer conn.Close()

	inbox := nats.NewInbox()
	replies := make(chan *nats.Msg, *count)
	sub, err := conn.ChanSubscribe(inbox, replies)
	if err != nil {
		return err
	}
	defer sub.Unsubscribe()

	if err := conn.Flush(); err != nil {
		return err
	}

	for i := 0; i < *count; i++ {
		payload := fmt.Sprintf("%s-%d", *message, i)
		if err := conn.PublishRequest(*subject, inbox, []byte(payload)); err != nil {
			return err
		}
	}

	if err := conn.Flush(); err != nil {
		return err
	}

	received := 0
	deadline := time.After(*timeout)
	msg := new(nats.Msg)
	for received < *count {
		select {
		case msg = <-replies:
			if msg == nil {
				continue
			}
			received++
		case <-deadline:
			return fmt.Errorf("timed out waiting for replies (%d/%d)", received, *count)
		}
	}
	fmt.Printf("final reply out of %d: %s\n", *count, strings.TrimSpace(string(msg.Data)))

	return nil
}

func replyCommand(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("reply", flag.ContinueOnError)
	url := flags.String("url", envOrDefault("NATS_URL", nats.DefaultURL), "NATS server URL to subscribe on")
	subject := flags.String("subject", "demo.requests", "request subject to service")
	queue := flags.String("queue", "requestreply", "queue group name used to load-balance responders")
	replyText := flags.String("reply", "pong", "payload to send back as the reply")
	if err := flags.Parse(args); err != nil {
		return err
	}

	conn, err := nats.Connect(*url)
	if err != nil {
		return err
	}
	defer conn.Close()
	sub, err := conn.QueueSubscribe(*subject, *queue, func(m *nats.Msg) {
		if m == nil {
			return
		}
		if m.Reply == "" {
			return
		}
		resp := *replyText
		if err := conn.Publish(m.Reply, []byte(resp)); err != nil {
			fmt.Fprintf(os.Stderr, "failed to publish reply: %v\n", err)
		}
	})
	if err != nil {
		return err
	}
	defer sub.Unsubscribe()

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	fmt.Printf("replying on %s in queue %s at %s\n", *subject, *queue, *url)
	<-ctx.Done()
	return nil
}

func envOrDefault(name, fallback string) string {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback
	}
	return value
}
