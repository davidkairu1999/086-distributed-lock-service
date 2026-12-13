"""Explicit local service startup and finite contenders; no secret-bearing stdout."""

import argparse
import asyncio
import json
import os
import select
import socket
import stat
import sys

import uvicorn

from .api import create_app
from .authority import initialize
from .client import Configuration, FenceClient, new_attempt, ownership, public_grant
from .models import FenceError, Mutation
from .resource import ReceiptQuery


def listener(fd):
    if type(fd) is not int or fd < 3:
        raise FenceError("invalid_listener", 422)
    try:
        duplicate = socket.socket(fileno=os.dup(fd))
        try:
            address = duplicate.getsockname()
            if (
                duplicate.family != socket.AF_INET
                or duplicate.type != socket.SOCK_STREAM
                or address[0] != "127.0.0.1"
                or not 1 <= address[1] <= 65535
            ):
                raise FenceError("invalid_listener", 422)
            duplicate.listen(32)
        finally:
            duplicate.close()
    except OSError as error:
        raise FenceError("invalid_listener", 422) from error


def wait_gate(fd):
    try:
        if type(fd) is not int or fd < 3 or not stat.S_ISFIFO(os.fstat(fd).st_mode):
            raise FenceError("invalid_gate", 422)
        ready, _, _ = select.select([fd], [], [], 8)
        if not ready or os.read(fd, 1) != b"G":
            raise FenceError("gate_closed", 408)
    except OSError as error:
        raise FenceError("invalid_gate", 422) from error
    finally:
        if type(fd) is int and fd >= 3:
            os.close(fd)


async def contend(configuration, operation_id, delta, gate_fd=None, start_fd=None):
    # Validate public arguments before acquiring any authority.
    ReceiptQuery(operation_id=operation_id)
    if type(delta) is not int or not 1 <= delta <= 100:
        raise FenceError("invalid_request", 422)
    async with FenceClient(configuration) as client:
        await client.health("coordinator")
        await client.health("resource")
        status = await client.lock_status()
        if start_fd is not None:
            print(json.dumps({"event": "ready", "pid": os.getpid()}), flush=True)
            await asyncio.to_thread(wait_gate, start_fd)
        attempt = new_attempt(status.boot_id)
        lease = await client.acquire(attempt)
        if gate_fd is not None:
            print(json.dumps({"event": "acquired", "grant": public_grant(lease.grant)}), flush=True)
            await asyncio.to_thread(wait_gate, gate_fd)
        mutation = Mutation(
            grant=lease.grant,
            owner_token=attempt.owner_token,
            operation_id=operation_id,
            delta=delta,
        )
        result = await client.mutate(mutation)
        released = False
        try:
            await client.release(ownership(attempt, lease.grant))
            released = True
        except FenceError as error:
            if error.code not in ("stale_boot", "stale_lease"):
                raise
        return {"status": "committed", **result.model_dump(), "lease_released": released}


async def status(configuration):
    async with FenceClient(configuration) as client:
        await client.health("coordinator")
        await client.health("resource")
        return {
            "lock": (await client.lock_status()).model_dump(),
            "counter": (await client.counter_status()).model_dump(),
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    init = commands.add_parser("init")
    init.add_argument("--workspace", required=True)
    for role in ("coordinator", "resource"):
        serve = commands.add_parser(role)
        serve.add_argument("--workspace", required=True)
        bound = serve.add_mutually_exclusive_group(required=True)
        bound.add_argument("--port", type=int)
        bound.add_argument("--fd", type=int)
    for operation in ("status", "contend"):
        client = commands.add_parser(operation)
        client.add_argument("--coordinator-port", type=int, required=True)
        client.add_argument("--resource-port", type=int, required=True)
        if operation == "contend":
            client.add_argument("--operation-id", required=True)
            client.add_argument("--delta", required=True, type=int)
            client.add_argument("--gate-fd", type=int, help=argparse.SUPPRESS)
            client.add_argument("--start-fd", type=int, help=argparse.SUPPRESS)
    args = parser.parse_args()
    try:
        if args.command == "init":
            result = initialize(args.workspace)
        elif args.command in ("coordinator", "resource"):
            if args.fd is not None:
                listener(args.fd)
            elif not 1 <= args.port <= 65535:
                raise FenceError("invalid_port", 422)
            app = create_app(args.workspace, args.command)
            try:
                uvicorn.run(
                    app,
                    host="127.0.0.1",
                    port=args.port or 0,
                    fd=args.fd,
                    loop="asyncio",
                    http="h11",
                    ws="none",
                    workers=1,
                    limit_concurrency=16,
                    backlog=32,
                    timeout_keep_alive=2,
                    timeout_graceful_shutdown=3,
                    access_log=False,
                    log_level="error",
                )
            finally:
                app.state.store.close()
            return 0
        else:
            configuration = Configuration(args.coordinator_port, args.resource_port)
            result = asyncio.run(
                status(configuration)
                if args.command == "status"
                else contend(
                    configuration, args.operation_id, args.delta, args.gate_fd, args.start_fd
                )
            )
        print(json.dumps(result, sort_keys=True), flush=True)
        return 0
    except (FenceError, ValueError, OSError) as error:
        # Never print arbitrary exception contents: they may contain an input token.
        print(
            json.dumps({"status": "failed", "error": getattr(error, "code", "invalid_request")}),
            flush=True,
        )
        return 1


if __name__ == "__main__":
    sys.exit(main())
