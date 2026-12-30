#!/usr/bin/env python3
"""Goes back to moments of a protected machine that nobody noted, and asks the machine as it was then how far it had come.

    past.py HOST PORT MACHINE [POINTS] [BACK]

teller.py runs in the machine and counts its steps in memory alone. Here one caller asks for step after step, and notes when each
was asked and when it was answered. Meanwhile POINTS times (20) the machine is captured as it was at some moment of the last BACK
seconds (15). From each point a machine is started, and the number it says has to be the one of that moment: no answer that was
out by then is missing, and no step that was asked only later is there. Then everything that was made is removed.

Uses vx, set up as virtax-install leaves it. Ends with a line of JSON, and with 1 if a number was wrong or a point was not made.
"""
import concurrent.futures, datetime, json, random, socket, subprocess, sys, threading, time

host, port, machine = sys.argv[1], int(sys.argv[2]), sys.argv[3]
points, back = (int(sys.argv[i]) if len(sys.argv) > i else d for i, d in ((4, 20), (5, 15)))
AHEAD = 0.005  # The clocks of this computer and of the machine's server may differ by so much.
COUNT = "import socket; s = socket.create_connection(('127.0.0.1', 7000)); s.sendall(b'COUNT\\n'); print(s.makefile().readline())"
asked, answered, over, silence = [], [], threading.Event(), [0.0]


def vx(*words):
    done = subprocess.run(["vx", "--json", *words], capture_output=True, text=True, timeout=300)
    if done.returncode:
        raise RuntimeError(f"vx {' '.join(words[:3])}: {(done.stderr or done.stdout).strip()[:300]}")
    return json.loads(done.stdout) if done.stdout.strip() else {}


def caller():
    with socket.create_connection((host, port), timeout=60) as stream:
        stream.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        lines, last = stream.makefile("rb"), time.time()
        while not over.is_set():
            asked.append(time.time())
            stream.sendall(b"%d %d\n" % (len(asked), random.getrandbits(60)))
            if not lines.readline().startswith(b"%d " % len(asked)):
                raise RuntimeError(f"step {len(asked)} is not answered: the machine that runs on lost something")
            now = time.time()
            answered.append(now)
            silence[0], last = max(silence[0], now - last), now
            time.sleep(0.001)


def found(what, where):
    """The first value under this name, however deep."""
    if isinstance(where, dict) and isinstance(where.get(what), str):
        return where[what]
    inner = where.values() if isinstance(where, dict) else where if isinstance(where, list) else []
    return next((value for value in (found(what, it) for it in inner) if value), None)


def count(of):
    """How many steps the teller in this machine took, and which teller it is."""
    done = subprocess.run(["vx", "machine", "exec", of, "--", "python3", "-c", COUNT], capture_output=True, text=True, timeout=60)
    words = done.stdout.split()
    if len(words) != 3 or words[0] != "STEPS":
        raise RuntimeError(f"{of} does not say how far it is: {done.stdout[:200]} {done.stderr[:300]}")
    return int(words[1]), words[2]


def moment(number):
    """One point: how long it took until it was taken and until a machine from it answered, and what was wrong, if anything."""
    began, made, disk = time.time(), None, None
    then = began - random.uniform(0.05, back)
    at = datetime.datetime.fromtimestamp(then, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    point = vx("machine", "capture", machine, "--at", at, "--name", f"past-{number}")["id"]
    try:
        while True:
            now = vx("point", "get", point)
            if now.get("failed"):
                raise RuntimeError(f"point {number} failed: {now['failed']}")
            was = now.get("moment", {}).get("was")
            if was:
                break
            time.sleep(0.05)
        taken = time.time() - began
        was = datetime.datetime.fromisoformat(was).timestamp()
        vx("point", "wait", point)
        boot = now["disks"][0]["disk"]
        disk = vx("disk", "copy", boot, "--name", f"past-{number}")["id"]
        made = vx("machine", "create", disk, "--point", point, "--net", f"eth0={network}", "--name", f"past-{number}", "--wait")["id"]
        steps, teller = count(made)
        steps -= before
        answers = time.time() - began
        least = sum(1 for at in answered if at <= was - AHEAD)
        most = sum(1 for at in asked if at <= was + AHEAD)
        wrong = None
        if not least <= steps <= most:
            wrong = f"at {was:.3f} it was at {least} to {most}, and it says {steps}"
        elif teller != born:
            wrong = "its teller is another one: it did not go on, it was started"
        elif was > then or then - was > 1:
            wrong = f"asked for {then:.3f}, it is of {was:.3f}"
        print(f"  {began - then:6.3f} s ago: it was at step {least} to {most}, and says {steps}; made in {taken:.2f} s, answers after {answers:.2f} s{'  WRONG: ' + wrong if wrong else ''}", flush=True)
        return taken, answers, then - was, wrong
    finally:
        if made:
            vx("machine", "stop", made, "--force", "--wait")
            vx("machine", "remove", made)
        if disk:
            vx("disk", "remove", disk)
        vx("point", "remove", point)


before, born = count(machine)
network = found("network", vx("machine", "get", machine)["shape"])
threading.Thread(target=caller, daemon=True).start()
time.sleep(back + 1)
results, wrongs = [], []
with concurrent.futures.ThreadPoolExecutor(3) as pool:
    for result in concurrent.futures.as_completed([pool.submit(moment, number) for number in range(points)]):
        try:
            results.append(result.result())
            wrongs += [results[-1][3]] if results[-1][3] else []
        except Exception as error:
            print(f"  WRONG: {error}", flush=True)
            wrongs.append(str(error))
over.set()
time.sleep(0.1)
middle = lambda place: round(sorted(result[place] for result in results)[len(results) // 2], 3) if results else None
print(json.dumps({"points": points, "right": len(results) - sum(1 for result in results if result[3]), "wrong": wrongs, "steps": len(answered),
                  "taken_p50_s": middle(0), "answers_p50_s": middle(1), "before_what_was_asked_p50_s": middle(2),
                  "longest_silence_of_the_machine_that_ran_on_s": round(silence[0], 3)}), flush=True)
sys.exit(bool(wrongs) or len(results) < points)
