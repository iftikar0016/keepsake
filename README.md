# Keepsake

**Cut the power of every server at once. The virtax machines on them go on where they were.** The same processes, the same memory, the same open connections. It is not a restart: nobody outside is ever told anything that is then forgotten.

```text
$ vx machine protect mch_5247b9f7c0c55987ce45 --wait
The machine mch_5247b9f7c0c55987ce45 is protected.

$ vx machine get mch_5247b9f7c0c55987ce45
       Phase: running
      Worker: server-b
   Protected: by server-b (runs it), server-a and server-c
```

This is a fork of [virtax](https://github.com/boxd-sh/virtax) 0.1.26 with one new thing in it, made for the virtax holiday hackathon.

| What happened to three servers with two busy machines on them | Rounds | Callers heard nothing for | Forgotten |
|---|---|---|---|
| The monitor of a machine is killed with `kill -9` | 12 | 0.4 s, at most 0.6 s | 0 |
| The server a machine runs on goes down, without a shutdown | 36 | 0.45 s, at most 0.8 s | 0 |
| All three servers go down in the same instant | 18 | until two had booted: 41 s, at most 58 s | 0 |

One of the machines has its state in memory alone, the other is a Postgres with one transaction left open through it all. Two programs outside [hold them to every answer they ever gave](#how-it-was-tested). Without protection a machine survives none of the three. When its monitor is killed it stays stopped. When its server goes down it [waits until that server is back](https://docs.virtax.dev/setup/worker-failure), and starts anew from its disk: what it had in memory is gone, and so are its callers' connections.

## How it works

Up to several hundred times a second the machine stands still, for about 0.3 ms. Everything it is by then goes to a **keeper** on each of three servers: the memory that changed, its processors and devices, what its disks were told to write. What the machine says to the outside waits until two of the three have that save on their disks.

![One save: a machine works out an answer, which is held back. It stands still for about 0.3 ms, and runs on. Each of three keepers writes the save down and flushes it. When the second one has it, the answer goes out.](proof/pictures/save.svg)

Six rules carry the promise. Each is checked by a test, and each was broken on purpose to see the test fail.

1. **Two of three.** A save is confirmed once two keepers have it, and everything before it, flushed to their disks.
2. **Hold back.** What a machine says goes out only after a save taken later is confirmed. That is true for its packets, its console and everything that leaves through virtax's own channel.
3. **One at a time.** A monitor runs a machine in a *term*. A keeper promises each term to one server, never one below, and from then on refuses the monitor of an older one.
4. **Newest wins.** A server goes on with a machine once two keepers promised it a new term, from the newest save either of them has.
5. **Refused means over.** A monitor that is refused ends at once and lets nothing more out.
6. **The volume stands still.** While a machine is kept, nothing is written to its virtax volumes. Its writes are in its saves.

Why no confirmed save is ever lost: two keepers have it, and a new term asks two. So at least one was asked that has it, and had it promised first, it would have refused the save.

The same path is taken whatever failed. The worker finds a machine that should run and has no monitor, asks its keeper, and goes on from the newest save. A dead monitor, a dead server and a power cut of all of them differ only in who asks.

## What was hard

**Finding what changed, hundreds of times a second.** Stopping a machine costs little. Finding the pages it wrote costs a lot: KVM protects each page again after every look, and the next write to it is a fault, some 16 µs on our servers. With that a busy Postgres kept 1% of its speed. So pages that are written all the time stay unprotected and are compared instead, and one is protected again once it was quiet for a while. While the machine stands still they are only copied, by the machine's own idle processors too; they are compared after it goes on. With a busy Postgres it stands still for 0.31 ms a time ([`pages.rs`](worker/vmm/src/vm/kept/saver/pages.rs)).

**Not falling behind.** A program can change more than the keepers' disks take in; a vacuum of Postgres does. Saves then grew to 150 MB, and whoever waited for an answer waited three seconds behind them. Now a disk changes at most 1 MB for one save, and the processors stand still while more than 4 MB are on their way. A machine that does too much is slowed down, not silenced ([`saver.rs`](worker/vmm/src/vm/kept/saver.rs)).

**Not stopping the devices.** virtax can save a machine by quieting its devices, which takes milliseconds. Here a network card and a disk served by the monitor itself shut within microseconds, at a point where nothing is half done. A read from the pool that is under way at that moment is noted by its place in the queue, and done again by whoever goes on ([`net.rs`](worker/vmm/src/vm/kept/net.rs), [`disk.rs`](worker/vmm/src/vm/kept/disk.rs)).

**Going on in milliseconds, whatever the size.** On each of the other two servers a second monitor stands by. It is fed every save by its keeper, so it has the memory already, and going on takes it 5 to 27 ms, with 128 MB as with 8 GB ([`standby.rs`](worker/vmm/src/vm/kept/standby.rs)).

**Time.** A machine that goes on elsewhere must not see its clocks jump back, and KVM quietly ignores a clock set close to what it expects. A test met that at its nineteenth takeover; now the offset itself is set. And a guest that was gone for three hours charged them to whichever program had been running, which then got no processor for as long. Now its scheduler's clock stands still meanwhile, as in a computer that slept.

**Beginning without anybody noticing.** The first copy of a machine's memory takes seconds. Meanwhile nothing is held back, so nobody may go on from those saves, and the disks write to the volumes as well, so that a crash then is one like any other. Once two keepers have everything, a single save closes the door behind it: callers hear nothing for some 20 ms, however large the machine is.

**Being right when everything dies.** The keeper's journal has two halves in turn, a save is one write and one flush, and a torn one is never taken for a whole one. Everything that says who may go on is decided by a few small functions, and those are tried in every order of events ([`rules.rs`](worker/keeper/src/rules.rs)).

**Callers who wait, and callers who only listen.** After a long outage a caller's TCP may wait up to two more minutes before it sends again. So a machine that goes on tells its callers' kernels that the way is open, as [RFC 6069](https://www.rfc-editor.org/rfc/rfc6069) has it, and they send at once ([`wake.rs`](worker/bin/src/work/wake.rs)). One that only listens is known to no new server, and what the machine sends it would be dropped there. So a machine's open connections are told to its other two servers, and written down.

**Ending it.** While a machine is kept its volumes stand still, and anybody may open them. Once it is protected no more it writes to them itself, and then nobody may go on from an old save, ever. So first two keepers have to forget the machine, for good and on their disks, and only then the volumes move.

## How it was tested

**On three servers, crashed for real.** Three cloud servers, virtual machines themselves, run virtax. A fourth has the pool and the public addresses, and a fifth, outside, talks to the machines and judges. A crash is `echo b > /proc/sysrq-trigger`: the kernel starts again at once, with no shutdown and nothing written that was not written yet. For "all three" it is done on all of them within the same millisecond. A round counts only if what was to go down did go down. The scripts are in [`proof/`](proof), and every round is a line in [`proof/results/`](proof/results).

Two judges keep account of all the machines ever said, and compare:

- [`customer.py`](proof/customer.py) holds 20 connections to [`teller.py`](proof/teller.py), a program whose state is nowhere but in its memory. Each question depends on every answer before it. So a step taken back, a wrong answer, a restart, a closed connection and a silent one are all noticed. Two more connections only listen.
- [`bank.py`](proof/bank.py) moves money in a Postgres over 8 connections, and in the end looks for every commit it was told of. One transaction is opened before the crash and committed after it.

The last build went through 84 rounds in a row, and every one went well:

| | Rounds | Callers heard nothing for: half of the rounds | At most |
|---|---|---|---|
| The monitor is killed | 12 | 0.4 s | 0.55 s |
| The monitor freezes for 4 s and wakes again | 6 | 0.39 s | 0.44 s |
| Its server is cut off from the other two for 12 s, and lives on | 6 | 0.36 s | 0.52 s |
| Its server goes down | 36 | 0.45 s | 0.78 s |
| Its server goes down, and then the next one | 6 | 31 s | 42 s |
| All three servers go down at once | 18 | 41 s | 58 s |

With two servers gone a machine waits until one of them has booted again. In these rounds the judges checked 10.2 million answers and 586,381 commits. None was forgotten, none was wrong, and no connection closed.

**With other machines.** The same was done with a Debian that boots by its own firmware and knows nothing of virtax, and with a Postgres on four processors, 3 GB of memory and two disks: 19 rounds, of every kind. That found the worst fault of all: a machine that wrote a gigabyte at once, as that Debian's firmware does when it starts, was silent to its keepers for a second and taken for dead, just as its protection began.

**On disks that forget.** A cloud server's disk never loses what was written and not flushed, a real one may. So the servers' state was put on a disk that does ([`strict-disk.sh`](proof/strict-disk.sh)): 24 crashes, 19 of them of all three servers at once, all well. The control: with a disk under the keepers that says it flushed and did not, the judges fail the round, as they have to.

**Page by page.** After a power cut under load, before any machine goes on, what the three keepers have of it is compared: memory, state and disk ([`compare.sh`](proof/compare.sh)). 6 rounds, not one page different.

**Every order of events.** What a keeper does with a message is decided by [a few small functions](worker/keeper/src/rules.rs). [A model](worker/keeper/src/rules/model.rs) runs them through every order in which three keepers, monitors, claims, lost and late messages and crashes can meet: 13.4 million states. Twelve mistakes are put in on purpose, one at a time, and each is found.

**Power cuts in the middle of writing.** The keeper's files are on a simulated disk whose power goes after any number of writes. Each sector written since the last flush is then found as it was after any of those writes, or before all of them. 10,240 cuts, and what is read back is always exactly one whole save, and none that was confirmed is missing.

**A guest that checks itself.** On one server, the monitor is killed again and again while a small guest watches its own memory, its disk, its clocks and one open connection. After 3,000 saves the copy that stands by was compared with what a keeper has, byte for byte. And a keeper that had heard every save of a running machine was compared with one that had just been given all of its memory anew: a page that the search for changes misses would show there.

**Read again from the start.** Once it all worked, every part was gone through once more, only to look for what could go wrong. That found 30 faults, and each was fixed with a test that fails without the fix. The worst could have lost a confirmed save in a power cut. A review from outside then named two more ways to lose something confirmed: every server goes down in the moment protection begins, and the keepers' disks fill up. Both are closed, each with a test that fails without it. The long runs on the servers found more, of the kind no reader sees: after a restart a server had two copies of one machine in its books and lost sight of the one that was running, which later wrote old pages over the machine. What was found, and how, is in the commit messages.

## What it costs

Every answer waits until two servers have it. On these servers that is 1.3 ms more, of which 0.7 are the flush of a cloud disk. Whoever asks one small question after the other pays it each time, work inside the machine hardly notices. Measured by [`cost.sh`](proof/cost.sh) from outside, through virtax's ingress; each figure is the middle one of three or four runs. The machines have one processor and 1 GB of memory:

| | Without protection | Protected |
|---|---|---|
| One caller asks `teller.py`, again and again | 3,420 answers a second, 0.29 ms each | 620 a second, 1.55 ms each |
| Twenty callers do | 12,229 a second, 1.6 ms | 5,992 a second, 3.4 ms |
| One client moves money in Postgres, five questions for each transaction | 638 a second, 1.5 ms | 114 a second, 8.4 ms |
| Eight clients do | 1,513 a second, 5.1 ms | 340 a second, 22 ms |
| `pgbench` inside the machine, eight clients | 1,491 a second | 1,499 a second |

While Postgres vacuums its tables under that load, the longest anybody waited was 0.4 s, or 0.8 s with `vacuum full`. Without protection it is less than 0.1 s.

A machine that is as busy as these takes 0.7 to 1 more processor of its server for finding what changed, and a fifth of one on each server for its keeper and its copy. On its own server it needs up to as much memory again, for the pages it writes. It needs its memory a second time on each of the other two servers, where the copy stands by, and on each keeper's disk its memory, what it wrote, and a journal of 256 MB. So protect what has to survive, not everything.

Our servers are virtual machines themselves (4 processors each, a network disk), where every fault and every exit of a guest costs several times what it does on a real computer. There it should cost less. We had none to measure it on.

## What it does not do

- **It does not save a program from its own bugs.** If the program in a machine crashes, the crash is in its saves too. This is about monitors, servers and power.
- **It needs three servers, and two of them to go on.** With one left, a machine waits until a second is back. If the disks of two are lost for good, so are its saves.
- **Connections a machine opened itself to the outside are lost** when another server goes on with it: they left under the old server's address. Those that callers opened to it stay.
- **A connection opened in the last 100 ms before a crash may be unknown to the other servers.** A caller who only listens on it hears nothing until it says something itself.
- **If the server with the public addresses loses its power as well**, the machines go on, and so does everybody who asks them something. Who only listens hears nothing until it says something itself, since virtax's ingress node forgot the connection.
- **A keeper with less than 1 GB free on its disk takes in no more.** If that happens to two of the three, callers wait until there is room. Nothing is lost.
- **`vx machine exec` and logs being followed end** when another server goes on, and have to be asked for again.
- **While it is protected, a machine cannot be paused, hibernated, captured, moved or resized, and no disk can be plugged or copied.** `vx machine unprotect` first. Space its files give up is only returned to the pool afterwards, and memory it does not use to its server.
- **A server that dies while a machine is being stopped or unprotected** makes that machine wait until the server is back.
- **It was tried on x86-64 with Intel processors only.** The code for arm64 compiles, and has never run.
- **What goes to the keepers is not encrypted.** They only talk to whoever proves to have the cluster's node key, but a machine's memory crosses the servers' network in clear, as its disks do on the way to virtax's pool.

## Try it

**On one Linux computer** with KVM (x86-64, `sudo`, Rust and a C compiler), without a cluster:

```sh
proof/here.sh
```

It builds the monitor and the keeper, runs a machine with three keepers beside it, kills its monitor 90 times while one connection stays open, compares the copies, and runs the keepers' own tests. On a new cloud server with Ubuntu 24.04, 12 processors and nested virtualization that took 4 minutes, building included.

**On three servers.** Set up a virtax 0.1.26 cluster with three workers as [its guide says](https://docs.virtax.dev/setup/install), then stop its machines and put these programs in the place of its own:

```sh
proof/install.sh cluster.toml        # builds, copies, and starts a keeper on each worker
vx machine protect MACHINE --wait
```

[`proof/setup.sh`](proof/setup.sh) makes the two machines of the tests, and [`proof/cut.sh`](proof/cut.sh) crashes servers (`one`, `all`, `monitor` or `both`). Only on servers that nothing else runs on.

## What is new, and where

Everything below was made during the hackathon, from 29 December 2026 on. The rest is virtax 0.1.26 as it was; [its own README](README.virtax.md) is kept.

| Part | What it does | Lines | Lines of tests |
|---|---|---|---|
| [`worker/keeper`](worker/keeper) | The keeper: journal, promises, claims, noticing a silent server | 5,500 | 4,100 |
| [`worker/vmm`](worker/vmm/src/vm/kept) | In the monitor: finding what changed, the net and the disk that shut within microseconds, holding back, going on from a save, standing by | 11,000 | 6,500 |
| [`worker/bin`](worker/bin/src/work/protect.rs) | In the worker: protecting, taking over, open connections, waking callers | 3,600 | 2,500 |
| [`cluster`](cluster/src/apply/protect.rs) | In the cluster's state: who keeps a machine, in which term, and what is refused meanwhile | 600 | 1,000 |
| `vx`, the API, the Rust and TypeScript SDKs | `vx machine protect` and `unprotect`, and what `vx machine get` says | 250 | 130 |
| [`proof`](proof) | The judges and the crashes | 600 | |

The kernel module, the guest's kernel, the storage format and the network programs are virtax's, unchanged. Nothing has to be installed in a machine, and its programs do not know that they are protected.

One fault of virtax 0.1.26 itself turned up in the long runs and is fixed here: a storage thread could come to wait for its own end, and panicked ([`workers.rs`](worker/storage/src/vhost/workers.rs)).

virtax's licences hold for all of it, for the new files as for those around them ([`LICENSE`](LICENSE)).

## Before this

Holding back what a machine says until its state is safe elsewhere is from [Remus](https://www.usenix.org/legacy/event/nsdi08/tech/full_papers/cully/cully.pdf) (2008), for one standby and one failure at a time. KeyKOS wrote a whole system's state to disk every few minutes in the 1980s and went on from it after a power cut. This puts the two together with three keepers that vote, inside a system that has its own storage, network and cluster, and at a few milliseconds.
