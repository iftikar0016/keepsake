#!/usr/bin/env python3
"""Asks a web application for whole pages as a browser does: compressed, and each caller over one connection that stays open.

    pages.py HOST PORT SECONDS CALLERS PATH [BODY]      with a BODY it posts that; TOKEN is a variable of the environment

Ends with a line of JSON: pages a second, within how many milliseconds half of them and 99 in 100 were there, and their size.
"""
import http.client, json, os, sys, threading, time

host, port, seconds, callers, path = sys.argv[1], int(sys.argv[2]), float(sys.argv[3]), int(sys.argv[4]), sys.argv[5]
body = sys.argv[6] if len(sys.argv) > 6 else None
headers = {"Accept-Encoding": "gzip"}
if body:
    headers |= {"Authorization": f"token {os.environ['TOKEN']}", "Content-Type": "application/json"}
took, size, wrong = [], 0, []
begun = time.monotonic()


def caller():
    global size
    try:
        to = http.client.HTTPConnection(host, port, timeout=60)
        while time.monotonic() < begun + seconds:
            asked = time.monotonic()
            to.request("POST" if body else "GET", path, body, headers)
            answer = to.getresponse()
            page = answer.read()
            took.append(time.monotonic() - asked)
            size = len(page)
            if answer.status != (201 if body else 200):
                return wrong.append(f"{answer.status} {page[:80]!r}")
    except (OSError, http.client.HTTPException) as error:
        wrong.append(repr(error))


threads = [threading.Thread(target=caller) for _ in range(callers)]
[thread.start() for thread in threads]
[thread.join() for thread in threads]
passed, took = time.monotonic() - begun, sorted(took) or [0.0]
at = lambda share: round(took[min(len(took) - 1, int(len(took) * share))] * 1000, 1)
print(json.dumps({"a_second": round(len(took) / passed, 1), "p50_ms": at(0.5), "p99_ms": at(0.99), "bytes": size, "wrong": wrong[:3]}))
sys.exit(1 if wrong else 0)
