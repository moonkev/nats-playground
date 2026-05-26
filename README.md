# nats-playground

A minimal Go project that publishes to and subscribes from a NATS server.

## Prerequisites

- Go 1.22 or newer
- A running NATS server

## Run locally

Start NATS with Docker:

```bash
docker run --rm -p 4222:4222 nats:2.10
```

Then subscribe in one terminal:

```bash
go run . subscribe -subject demo.events
```

Publish in another terminal:

```bash
go run . publish -subject demo.events -message "hello"
```

## Configuration

- `NATS_URL`: NATS server URL, defaults to `nats://127.0.0.1:4222`

## Request / Reply example

There's a small request/reply example under `requestreply/`. The replier services are included in `compose.yaml`.

Start everything with podman-compose (or Docker compose):

```bash
make up
```

This brings up:
- `nats` - the NATS server
- `subscriber` - the pub/sub subscriber (from `pubsub`)
- `replier-*` - multiple request/reply responders (from `requestreply`)

Examples:

- Synchronous request (blocks until each reply or timeout):

```bash
# run a single synchronous request
go run ./requestreply request -subject demo.requests -message ping
```

- Asynchronous request (sends many requests, handles replies via an inbox):

```bash
# send 100 requests and print replies as they arrive
go run ./requestreply asyncrequest -subject demo.requests -message ping -count 100 -timeout 5s
```

You can also build the binaries with `make` and run them directly:

```bash
make            # builds both pubsub and requestreply binaries
./bin/requestreply asyncrequest -subject demo.requests -count 100
./bin/requestreply request -subject demo.requests -message ping
```

## JetStream Pull Consumer with Request/Reply example

The pull-consumer examples in Go, Python, and Java demonstrate pull-based consumption with request/reply semantics using JetStream. This combines the benefits of:
- **Load balancing**: Multiple workers on the same durable consumer automatically distribute requests
- **Backpressure**: Workers pull at their own pace
- **Persistence**: Requests are stored in JetStream; if a worker crashes, another can process pending requests
- **Sync/Async replies**: Requesters wait for responses; responders process and send replies back
- **Quiet mode**: The publish commands support `--quiet` / `-quiet` to suppress per-response output

### Go Pull Consumer

Bring up the stack (includes a `pull-worker` service):

```bash
make up
```

Run the pull worker locally:

```bash
go run ./pullconsumer pull -subject demo.pull.requests -stream PULL_DEMO -durable pull-workers -batch 1 -wait 5s
```

Send requests and receive responses:

```bash
go run ./pullconsumer publish --quiet -subject demo.pull.requests -stream PULL_DEMO -message pull-req -count 10 -timeout 5s
```

Using built binaries:

```bash
make build
./bin/pullconsumer pull -subject demo.pull.requests -stream PULL_DEMO -durable pull-workers -batch 1 -wait 5s
./bin/pullconsumer publish --quiet -subject demo.pull.requests -stream PULL_DEMO -message pull-req -count 10 -timeout 5s
```

### Python Pull Consumer

Install its dependency locally:

```bash
/bin/python3 -m venv pullconsumer-py/.venv
pullconsumer-py/.venv/bin/python -m pip install -r pullconsumer-py/requirements.txt
```

Run the pull worker locally:

```bash
pullconsumer-py/.venv/bin/python pullconsumer-py/main.py pull --subject demo.pull.requests --stream PULL_DEMO --durable pull-workers --batch 1 --wait 5.0
```

Send requests and receive responses:

```bash
pullconsumer-py/.venv/bin/python pullconsumer-py/main.py publish --quiet --subject demo.pull.requests --stream PULL_DEMO --message pull-req --count 10 --timeout 5
```

You can also bring it up with compose:

```bash
make up
```

This adds a `pull-worker-py` service alongside the Go worker.

### Java Pull Consumer

Build the Java distribution:

```bash
make build-pullconsumer-java
```

Run the pull worker locally:

```bash
pullconsumer-java/build-java/install/pullconsumer-java/bin/pullconsumer-java pull -subject demo.pull.requests -stream PULL_DEMO -durable pull-workers -batch 1 -wait 5s
```

Send requests and receive responses:

```bash
pullconsumer-java/build-java/install/pullconsumer-java/bin/pullconsumer-java publish -quiet -subject demo.pull.requests -stream PULL_DEMO -message pull-req -count 10 -timeout 5s
```

You can also bring it up with compose:

```bash
make up
```

This adds a `pull-worker-java` service alongside the Go and Python workers.

### Shared Configuration

All pull workers use the same stream and durable consumer by default:
- stream: `PULL_DEMO`
- subject: `demo.pull.requests`
- durable: `pull-workers`

This allows multiple workers (across languages) to load-balance the same requests. Each worker processes a request, sends a response back to the requester's reply inbox, and acknowledges the message.

The compose stack runs 15 pull workers in total: 5 Go, 5 Python, and 5 Java.

Worker logs are tagged so you can see which implementation processed each request:
- Go: `[go] processing request: ...`
- Python: `[py] processing request: ...`
- Java: `[java] processing request: ...`

## Async Pull Consumer Publisher

The async publisher (in `pullconsumer-async/`) demonstrates concurrent request/reply patterns using JetStream pull consumers. Unlike the sequential publisher which waits for each response, the async publisher:

1. Publishes all requests immediately without waiting
2. Subscribes once to collect all responses concurrently
3. Shows higher throughput when multiple workers are available

This pattern is useful for request batching and higher-throughput scenarios.

Build and test:

```bash
make build-pullconsumer-async
./bin/pullconsumer-async publish --quiet -message "batch" -count 20 -timeout 10s
```

The output shows that responses arrive out-of-order (since they're processed concurrently by different workers):

```
[go-async] response 0: response to: batch-13
[go-async] response 1: response to: batch-7
...
sent 20 requests, received 20 responses in total
```

With 15 workers running (5 Go, 5 Python, 5 Java), all 20 requests are processed in parallel with microseconds of latency between request arrival and worker processing.
