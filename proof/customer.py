#!/usr/bin/env python3
"""Talks to teller.py from outside and holds it to every answer it ever gave.

    customer.py HOST PORT [SECONDS] [CONNECTIONS] [BYTES] [LISTENERS]

Each connection is opened once and never again. It sends a step, waits for the answer, checks it against what it worked out
itself, and sends the next, PAUSE seconds later if that variable of the environment says so. Of the listeners, two unless said otherwise, each says one word at the start and then only
listens: it is told something every 50 ms, and nothing it does itself ever wakes its connection. Whatever goes wrong is said at once and counted:
    broken      a connection was closed or reset, or nothing came for PATIENCE seconds (180, a variable of the environment)
    forgotten   the machine stands before a step it had answered
    wrong       an answer that is not the one it must be
    reborn      the process inside was started anew
Ends with a line of JSON, and with 1 if anything went wrong. Reads commands from standard input: "mark TEXT" notes a moment.
"""
import asyncio, hashlib, json, os, sys, time

host, port = sys.argv[1], int(sys.argv[2])
seconds, connections, size, listeners = (int(sys.argv[i]) if len(sys.argv) > i else d for i, d in ((3, 60), (4, 20), (5, 100), (6, 2)))
patience, pause = int(os.environ.get("PATIENCE", 180)), float(os.environ.get("PAUSE", 0))
wrongs = {"broken": 0, "forgotten": 0, "wrong": 0, "reborn": 0}
waits, answers, last, longest, born, marks = [], 0, time.monotonic(), (0.0, 0.0), None, []
heard, deaf = 0, 0.0
begun = time.monotonic()


def wrong(kind, what):
    wrongs[kind] += 1
    print(f"{time.monotonic() - begun:8.3f} {kind.upper()}: {what}", flush=True)


async def customer(number):
    global answers, last, longest, born
    try:
        reader, writer = await asyncio.open_connection(host, port)
    except OSError as error:
        return wrong("broken", f"connection {number} was never opened: {error}")
    step, chain = 0, b""
    while time.monotonic() < begun + seconds:
        text = os.urandom(size // 2).hex().encode() + b"\n"
        sent = time.monotonic()
        try:
            writer.write(b"%d %s" % (step + 1, text))
            line = await asyncio.wait_for(reader.readline(), patience)
        except TimeoutError:
            return wrong("broken", f"connection {number} heard nothing for {patience} s after step {step}")
        except OSError as error:
            return wrong("broken", f"connection {number} after step {step}: {error}")
        now = time.monotonic()
        if not line:
            return wrong("broken", f"connection {number} was closed after step {step}")
        if line.startswith(b"NOT"):
            return wrong("forgotten", f"connection {number}: {line.decode().strip()}")
        step, chain = step + 1, hashlib.sha256(chain + text).digest()
        at, told, who = (line.split() + [b""] * 3)[:3]
        if at != b"%d" % step or told != chain.hex().encode():
            return wrong("wrong", f"connection {number}, step {step}: {line[:60]!r}")
        if born is None:
            born = who
        elif born != who:
            born = who
            wrong("reborn", f"the process inside is another one now: {who.decode()}")
        answers += 1
        waits.append(now - sent)
        if now - last > longest[0]:
            longest = (now - last, last - begun)
        last = now
        if pause:
            await asyncio.sleep(pause)
    writer.close()


async def listener(number):
    """Hears numbered words that nobody asked for."""
    global born, heard, deaf
    try:
        reader, writer = await asyncio.open_connection(host, port)
        writer.write(b"LISTEN 50\n")
        at, chain, before = 0, b"", time.monotonic()
        while time.monotonic() < begun + seconds:
            line = await asyncio.wait_for(reader.readline(), patience)
            if not line:
                return wrong("broken", f"listener {number} was closed after word {at}")
            at, chain = at + 1, hashlib.sha256(chain + b"%d" % (at + 1)).digest()
            told, sum, who = (line.split() + [b""] * 3)[:3]
            if told != b"%d" % at or sum != chain.hex().encode():
                return wrong("wrong", f"listener {number}, word {at}: {line[:60]!r}")
            if born is None:
                born = who
            elif born != who:
                born = who
                wrong("reborn", f"the process inside is another one now: {who.decode()}")
            now = time.monotonic()
            heard, deaf, before = heard + 1, max(deaf, now - before), now
        writer.close()
    except TimeoutError:
        wrong("broken", f"listener {number} heard nothing for {patience} s after word {at}")
    except OSError as error:
        wrong("broken", f"listener {number}: {error}")


async def said():
    while line := await asyncio.get_running_loop().run_in_executor(None, sys.stdin.readline):
        marks.append((round(time.monotonic() - begun, 3), line.strip().removeprefix("mark ")))


async def tell():
    before = 0
    while True:
        await asyncio.sleep(1)
        print(f"{time.monotonic() - begun:8.3f} {answers - before:7d} answers, silent for {time.monotonic() - last:.3f} s", flush=True)
        before = answers


async def main():
    others = [asyncio.create_task(tell()), asyncio.create_task(said())]
    await asyncio.gather(*(customer(number) for number in range(connections)), *(listener(number) for number in range(listeners)))
    [other.cancel() for other in others]
    waits.sort()
    at = lambda share: round(waits[min(len(waits) - 1, int(len(waits) * share))] * 1000, 2) if waits else None
    print(json.dumps({"answers": answers, "a_second": round(answers / (time.monotonic() - begun)), "connections": connections, **wrongs,
                      "longest_silence_s": round(longest[0], 3), "longest_wait_s": round(waits[-1], 3) if waits else None, "it_began_s": round(longest[1], 3), "words_heard": heard, "longest_deaf_s": round(deaf, 3), "wait_ms": {"p50": at(.5), "p99": at(.99), "p999": at(.999)}, "marks": marks}), flush=True)


asyncio.run(main())
sys.stdout.flush()
os._exit(int(any(wrongs.values()) or not answers))  # Not held up by a read of standard input.
