import argparse
import asyncio
import os
import signal
from typing import Iterable

import nats
from nats.errors import TimeoutError as NatsTimeoutError
from nats.js.errors import FetchTimeoutError, NotFoundError


DEFAULT_URL = os.getenv("NATS_URL", "nats://127.0.0.1:4222")


async def ensure_stream(js, jsm, stream: str, subject: str) -> None:
    try:
        await jsm.stream_info(stream)
    except NotFoundError:
        await js.add_stream(name=stream, subjects=[subject])


async def publish_command(args: argparse.Namespace) -> None:
    nc = await nats.connect(args.url)
    try:
        js = nc.jetstream()
        jsm = nc.jsm()
        await ensure_stream(js, jsm, args.stream, args.subject)

        reply_inbox = nats.INBOX
        reply_sub = await nc.subscribe(reply_inbox, max_msgs=args.count)

        successful = 0
        for index in range(args.count):
            payload = f"{args.message}-{index}:{reply_inbox}".encode()
            try:
                await js.publish(args.subject, payload, headers={"Reply-To": reply_inbox})
            except Exception as err:
                print(f"publish failed: {err}")
                continue

            try:
                msg = await asyncio.wait_for(reply_sub.next_msg(), timeout=args.timeout)
                successful += 1
                if not args.quiet:
                    print(f"[py] response {index}: {msg.data.decode().strip()}")
            except asyncio.TimeoutError:
                if not args.quiet:
                    print(f"request {index}: no response")
            except Exception as err:
                if not args.quiet:
                    print(f"request {index}: error receiving response ({err})")

        print(f"sent {args.count} requests, received {successful} responses")
    finally:
        await nc.close()


async def pull_command(args: argparse.Namespace) -> None:
    nc = await nats.connect(args.url)
    try:
        js = nc.jetstream()
        jsm = nc.jsm()
        await ensure_stream(js, jsm, args.stream, args.subject)

        sub = await js.pull_subscribe(args.subject, durable=args.durable, stream=args.stream)

        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stop.set)
            except NotImplementedError:
                pass

        print(f"pulling requests from stream {args.stream} subject {args.subject} durable {args.durable}")

        while not stop.is_set():
            try:
                messages = await sub.fetch(args.batch, timeout=args.wait)
            except (NatsTimeoutError, FetchTimeoutError):
                continue

            for msg in messages:
                payload = msg.data.decode().strip()
                parts = payload.split(":", 1)
                request = parts[0]
                reply_to = parts[1] if len(parts) > 1 else ""
                print(f"[py] processing request: {request} (reply={reply_to})")

                # Send response back to the requester's reply inbox
                if reply_to:
                    response = f"response to: {request}".encode()
                    try:
                        await nc.publish(reply_to, response)
                    except Exception as err:
                        print(f"failed to publish response: {err}")

                try:
                    await msg.ack()
                except Exception as err:
                    print(f"ack failed: {err}")
    finally:
        await nc.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pullconsumer-py",
        description="Publish and pull JetStream messages using the Python NATS client.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    publish = subparsers.add_parser("publish", help="publish JetStream requests")
    publish.add_argument("--url", default=DEFAULT_URL, help="NATS server URL used for JetStream publishing")
    publish.add_argument("--stream", default="PULL_DEMO", help="JetStream stream to create or reuse")
    publish.add_argument("--subject", default="demo.pull.requests", help="JetStream subject to publish requests to")
    publish.add_argument("--message", default="pull request", help="message prefix used for generated payloads")
    publish.add_argument("--count", type=int, default=10, help="number of requests to publish")
    publish.add_argument("--timeout", type=float, default=5.0, help="maximum time to wait for each response, in seconds")
    publish.add_argument("--quiet", action="store_true", help="suppress response output")
    publish.set_defaults(func=publish_command)

    pull = subparsers.add_parser("pull", help="pull requests from JetStream")
    pull.add_argument("--url", default=DEFAULT_URL, help="NATS server URL used for JetStream consumption")
    pull.add_argument("--stream", default="PULL_DEMO", help="JetStream stream to bind to")
    pull.add_argument("--subject", default="demo.pull.requests", help="JetStream subject the consumer will pull from")
    pull.add_argument("--durable", default="pull-workers", help="JetStream durable consumer name")
    pull.add_argument("--batch", type=int, default=1, help="number of messages to fetch in each pull request")
    pull.add_argument("--wait", type=float, default=5.0, help="maximum time to wait for each pull request, in seconds")
    pull.set_defaults(func=pull_command)

    return parser


async def main(argv: Iterable[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    if getattr(args, "count", None) is not None and args.count <= 0:
        raise ValueError("count must be greater than zero")
    if getattr(args, "batch", None) is not None and args.batch <= 0:
        raise ValueError("batch must be greater than zero")

    await args.func(args)


if __name__ == "__main__":
    asyncio.run(main())