package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: pullconsumer-async <publish|pull> [flags]")
	}

	switch args[0] {
	case "publish":
		return publishAsyncCommand(args[1:])
	case "pull":
		return pullCommand(args[1:])
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func publishAsyncCommand(args []string) error {
	flags := flag.NewFlagSet("publish", flag.ContinueOnError)
	url := flags.String("url", envOrDefault("NATS_URL", nats.DefaultURL), "NATS server URL used for JetStream publishing")
	stream := flags.String("stream", "PULL_DEMO", "JetStream stream to create or reuse")
	subject := flags.String("subject", "demo.pull.requests", "JetStream subject to publish requests to")
	message := flags.String("message", "pull request", "message prefix used for generated payloads")
	count := flags.Int("count", 10, "number of requests to publish")
	timeout := flags.Duration("timeout", 5*time.Second, "maximum time to wait for all responses")
	quiet := flags.Bool("quiet", false, "suppress response output")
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

	js, err := conn.JetStream()
	if err != nil {
		return err
	}

	if err := ensureStream(js, *stream, *subject); err != nil {
		return err
	}

	replyInbox := nats.NewInbox()
	replySub, err := conn.SubscribeSync(replyInbox)
	if err != nil {
		return err
	}
	defer replySub.Unsubscribe()

	// Send all requests asynchronously without waiting
	if !*quiet {
		fmt.Println("Publishing all requests asynchronously...")
	}
	var wg sync.WaitGroup
	for i := 0; i < *count; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			payload := fmt.Sprintf("%s-%d:%s", *message, index, replyInbox)
			if _, err := js.PublishMsg(&nats.Msg{
				Subject: *subject,
				Data:    []byte(payload),
			}); err != nil {
				fmt.Fprintf(os.Stderr, "publish %d failed: %v\n", index, err)
			}
		}(i)
	}
	wg.Wait()
	if !*quiet {
		fmt.Printf("All %d requests sent\n", *count)
	}

	// Collect all responses with a single timeout for the entire operation
	if !*quiet {
		fmt.Println("Collecting responses...")
	}
	var responses int
	var responseMutex sync.Mutex
	deadline := time.Now().Add(*timeout)

	for i := 0; i < *count; i++ {
		timeRemaining := time.Until(deadline)
		if timeRemaining <= 0 {
			break
		}

		msg, err := replySub.NextMsg(timeRemaining)
		if err != nil {
			if !*quiet {
				fmt.Fprintf(os.Stderr, "response %d: no response (%v)\n", i, err)
			}
			continue
		}

		responseMutex.Lock()
		responses++
		responseMutex.Unlock()
		if !*quiet {
			fmt.Printf("[go-async] response %d: %s\n", i, strings.TrimSpace(string(msg.Data)))
		}
	}

	fmt.Printf("\nsent %d requests, received %d responses in total\n", *count, responses)
	return nil
}

func pullCommand(args []string) error {
	flags := flag.NewFlagSet("pull", flag.ContinueOnError)
	url := flags.String("url", envOrDefault("NATS_URL", nats.DefaultURL), "NATS server URL used for JetStream consumption")
	stream := flags.String("stream", "PULL_DEMO", "JetStream stream to bind to")
	subject := flags.String("subject", "demo.pull.requests", "JetStream subject the consumer will pull from")
	durable := flags.String("durable", "pull-workers", "JetStream durable consumer name")
	batch := flags.Int("batch", 1, "number of messages to fetch in each pull request")
	maxWait := flags.Duration("wait", 5*time.Second, "maximum time to wait for each pull request")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *batch <= 0 {
		return errors.New("batch must be greater than zero")
	}

	conn, err := nats.Connect(*url)
	if err != nil {
		return err
	}
	defer conn.Close()

	js, err := conn.JetStream()
	if err != nil {
		return err
	}

	if err := ensureStream(js, *stream, *subject); err != nil {
		return err
	}

	sub, err := js.PullSubscribe(*subject, *durable, nats.BindStream(*stream), nats.ManualAck())
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	fmt.Printf("pulling requests from stream %s subject %s durable %s\n", *stream, *subject, *durable)
	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}

		msgs, err := sub.Fetch(*batch, nats.MaxWait(*maxWait))
		if err != nil {
			if errors.Is(err, nats.ErrTimeout) {
				continue
			}
			return err
		}

		for _, msg := range msgs {
			data := strings.TrimSpace(string(msg.Data))
			parts := strings.Split(data, ":")
			request := parts[0]
			replyTo := ""
			if len(parts) > 1 {
				replyTo = parts[1]
			}
			fmt.Printf("[go-async] processing request: %s (reply=%s)\n", request, replyTo)

			// Send response back to the requester's reply inbox
			if replyTo != "" {
				response := fmt.Sprintf("response to: %s", request)
				if err := conn.Publish(replyTo, []byte(response)); err != nil {
					fmt.Fprintf(os.Stderr, "failed to publish response: %v\n", err)
				}
			}

			if err := msg.Ack(); err != nil {
				fmt.Fprintf(os.Stderr, "ack failed: %v\n", err)
			}
		}
	}
}

func ensureStream(js nats.JetStreamContext, stream, subject string) error {
	if _, err := js.StreamInfo(stream); err == nil {
		return nil
	}

	_, err := js.AddStream(&nats.StreamConfig{
		Name:     stream,
		Subjects: []string{subject},
	})
	if err == nil {
		return nil
	}

	if strings.Contains(err.Error(), "stream name already in use") {
		return nil
	}

	return err
}

func envOrDefault(name, fallback string) string {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback
	}
	return value
}
