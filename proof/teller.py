#!/usr/bin/env python3
"""Runs inside a protected machine. Everything it knows is in its memory only: a restart would forget all of it.

Each connection has an account that starts at 0. A line "N TEXT" asks for step N. The answer to it is "N CHAIN BORN": CHAIN
is a hash over all steps of this connection so far, BORN a number this process drew when it started. A step that does not
follow the last one is answered "NOT N, I AM AT M".

A line "COUNT" is answered "STEPS N BORN": how many steps were taken on all connections together.

A connection whose first line is "LISTEN MS" never says anything again: it is told "N CHAIN BORN" every MS milliseconds.
"""
import asyncio, hashlib, os, sys

BORN = os.urandom(6).hex()
steps = 0


async def serve(reader, writer):
    global steps
    at, chain = 0, b""
    try:
        while line := await reader.readline():
            number, _, text = line.partition(b" ")
            while number == b"LISTEN":
                at, chain = at + 1, hashlib.sha256(chain + b"%d" % (at + 1)).digest()
                writer.write(b"%d %s %s\n" % (at, chain.hex().encode(), BORN.encode()))
                await writer.drain()
                await asyncio.sleep(int(text) / 1000)
            if number.strip() == b"COUNT":
                writer.write(b"STEPS %d %s\n" % (steps, BORN.encode()))
                continue
            if int(number) != at + 1:
                writer.write(b"NOT %d, I AM AT %d\n" % (int(number), at))
                continue
            at, chain, steps = at + 1, hashlib.sha256(chain + text).digest(), steps + 1
            writer.write(b"%d %s %s\n" % (at, chain.hex().encode(), BORN.encode()))
    except (ConnectionError, ValueError):
        pass
    writer.close()


async def main():
    server = await asyncio.start_server(serve, "0.0.0.0", int(sys.argv[1]) if len(sys.argv) > 1 else 7000, limit=1 << 20)
    print("teller", BORN, "is ready", flush=True)
    await server.serve_forever()


asyncio.run(main())
