#!/usr/bin/env python3
"""Moves money in a Postgres inside a protected machine, from outside, and holds it to every commit it ever confirmed.

    bank.py HOST PORT [SECONDS] [CLIENTS]

Each client opens one connection and keeps it. It moves money between two accounts and writes the step down, in one
transaction. One more connection opens a transaction at the start, writes a row and a temporary table, and commits only at the
end: whatever happens to the servers meanwhile, that transaction has to live. At the end a new connection counts: each client's
steps are exactly those it was told are committed, and the bank adds up. Whoever hears nothing for PATIENCE seconds (180, a
variable of the environment) counts as wrong. Ends with a line of JSON, and with 1 if anything is wrong.
"""
import json, os, random, sys, threading, time
import psycopg

host, port = sys.argv[1], int(sys.argv[2])
seconds, clients = (int(sys.argv[i]) if len(sys.argv) > i else d for i, d in ((3, 60), (4, 8)))
where = f"host={host} port={port} user=postgres dbname=postgres connect_timeout=60 keepalives=0"
begun, last, longest = time.monotonic(), time.monotonic(), 0.0
committed, wrongs, waits, lock = [0] * clients, [], [], threading.Lock()


def wrong(what):
    wrongs.append(what)
    print(f"{time.monotonic() - begun:8.3f} WRONG: {what}", flush=True)


def client(number):
    global last, longest
    try:
        with psycopg.connect(where, autocommit=True) as bank:
            while time.monotonic() < begun + seconds:
                one, other, amount = random.randrange(1000), random.randrange(1000), random.randrange(1, 100)
                sent = time.monotonic()
                with bank.transaction():
                    for account, change in sorted([(one, -amount), (other, amount)]):
                        bank.execute("update account set balance = balance + %s where id = %s", (change, account))
                    bank.execute("insert into step values (%s, %s)", (number, committed[number] + 1))
                now = time.monotonic()
                with lock:
                    committed[number] += 1
                    waits.append(now - sent)
                    longest, last = max(longest, now - last), now
    except Exception as error:
        wrong(f"client {number} after {committed[number]} commits: {type(error).__name__}: {str(error).strip()}")


with psycopg.connect(where, autocommit=True) as bank:
    bank.execute("drop table if exists account, step, held; create table account (id int primary key, balance bigint); create table step (client int, step int, primary key (client, step)); create table held (says text)")
    bank.execute("insert into account select n, 0 from generate_series(0, 999) n")
held = psycopg.connect(where)
held.execute("create temporary table mine as select 42 as answer")
held.execute("insert into held values ('written before')")
patience = int(os.environ.get("PATIENCE", 180))
threads = [threading.Thread(target=client, args=(number,), daemon=True) for number in range(clients)]
last = time.monotonic()  # Making the tables is no silence.
[thread.start() for thread in threads]
while any(thread.is_alive() for thread in threads):
    before = sum(committed)
    time.sleep(1)
    print(f"{time.monotonic() - begun:8.3f} {sum(committed) - before:6d} commits, silent for {time.monotonic() - last:.3f} s", flush=True)
    if time.monotonic() - last > patience and time.monotonic() > begun + seconds:
        wrong(f"nothing was heard for {patience} s")
        print(json.dumps({"commits": sum(committed), "clients": clients, "wrong": len(wrongs), "longest_silence_s": round(time.monotonic() - last, 3)}), flush=True)
        os._exit(1)
def unheard():
    wrong(f"the last questions were not answered within {patience} s")
    print(json.dumps({"commits": sum(committed), "clients": clients, "wrong": len(wrongs), "longest_silence_s": round(time.monotonic() - last, 3)}), flush=True)
    os._exit(1)


watch = threading.Timer(patience, unheard)
watch.daemon = True
watch.start()
try:
    answer = held.execute("select answer from mine").fetchone()[0]
    held.commit()
    if answer != 42:
        wrong(f"the open transaction's own table says {answer}")
except psycopg.Error as error:
    wrong(f"the open transaction: {type(error).__name__}: {str(error).strip()}")
with psycopg.connect(where) as bank:
    has = dict(bank.execute("select client, count(*) from step group by client").fetchall())
    tops = dict(bank.execute("select client, max(step) from step group by client").fetchall())
    for number in range(clients):
        if has.get(number, 0) != committed[number] or tops.get(number, 0) != committed[number]:
            wrong(f"client {number} was told of {committed[number]} commits, the bank has {has.get(number, 0)} and its last is {tops.get(number, 0)}")
    if total := bank.execute("select sum(balance) from account").fetchone()[0]:
        wrong(f"the bank does not add up: {total}")
    if bank.execute("select count(*) from held").fetchone()[0] != 1:
        wrong("the row of the open transaction is not there")
watch.cancel()
waits.sort()
at = lambda share: round(waits[min(len(waits) - 1, int(len(waits) * share))] * 1000, 2) if waits else None
print(json.dumps({"commits": sum(committed), "a_second": round(sum(committed) / seconds), "clients": clients, "wrong": len(wrongs), "longest_silence_s": round(longest, 3), "longest_wait_s": round(waits[-1], 3) if waits else None, "commit_ms": {"p50": at(.5), "p99": at(.99)}}), flush=True)
sys.exit(bool(wrongs) or not sum(committed))
