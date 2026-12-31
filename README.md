# Keepsake

**Crash every server at once. A protected virtax machine goes on where it was.** The same processes, the same memory, its callers still connected. It is not a restart: nobody outside is ever told anything that is then forgotten.

[![A real recording that plays by itself. In one protected machine a payment is open in Postgres, a text is typed into an editor and never saved, and 20 connections are open. All four servers crash in the middle of the word "crash". The picture is dark and a clock runs. Then the word is finished, the payment is committed, and the connections go on.](proof/pictures/crash.gif)](https://youtu.be/NVeyjAcLwls)

*A real recording. A payment is open, a text was never saved, and 20 connections are open, all in one protected machine. All four servers of the cluster crash in the middle of a word, and 36 seconds later the word is finished. Only the wait is shortened.*

**[Watch the film](https://youtu.be/NVeyjAcLwls)** (2:17, with sound): the crash of all servers, how it works, and a deleted machine that comes back.

This is a fork of [virtax](https://github.com/boxd-sh/virtax) 0.1.27, made for the virtax holiday hackathon. In one minute:

- **What it does.** One command protects a machine while it runs: `vx machine protect`. From then on it goes on through a crash of its monitor, of its server, or of all servers at once. Nothing has to be installed in it.
- **How.** Each time the machine has said something, it stands still for about 0.3 ms, and what changed goes to three servers. What it said is held back until two of them have that on their disks. So whatever anybody has heard is already kept. [More](#how-it-works)
- **Is it true?** 198 rounds on real servers, 137 of them with servers crashed or cut off: 24.6 million answers were checked, and none was forgotten. In a lab on one computer, servers were crashed 26,645 more times. [More](#how-it-was-tested)
- **Try it** on one Linux computer, without a cluster: `proof/here.sh`, 9 minutes. [More](#try-it)
- **Read it** in twenty minutes: [seven places in the code](#what-is-new-and-where) carry the promise.
- **Before you use it:** [what it costs](#what-it-costs), and [what it does not do](#what-it-does-not-do).

```text
$ vx machine protect mch_5247b9f7c0c55987ce45 --wait
The machine mch_5247b9f7c0c55987ce45 is protected.

$ vx machine get mch_5247b9f7c0c55987ce45
       Phase: running
      Worker: server-b
   Protected: by server-b (runs it), server-a and server-c
```

| What happened to three servers with two busy machines on them | Rounds | Callers heard nothing for | Answers lost |
|---|---|---|---|
| The server a machine runs on goes down, without a shutdown | 24 | 0.45 s, at most 0.67 s | 0 |
| All three servers go down in the same instant | 8 | 37 s, at most 41 s, until two of them had booted | 0 |
| The monitor of a machine, the program that runs it, is killed with `kill -9` | 16 | 0.37 to 0.88 s, the more of its memory is in use; at most 1.14 s | 0 |
| Its server is cut off from the others for 12 s but not from its callers, or its monitor is frozen for 4 s, and runs on | 8 | 0.42 s, at most 0.60 s | 0 |

One of the machines has its state in memory alone, the other is a Postgres with one transaction left open through it all. Two programs outside [hold them to every answer they ever gave](#how-it-was-tested). Without protection a machine survives none of the first three. When its server goes down it [waits until that server is back](https://docs.virtax.dev/setup/worker-failure), and starts anew from its disk: what it had in memory is gone, and so are its callers' connections. When its monitor is killed it stays stopped.

A machine that is saved all the time can do more than survive:

- **A change to it counts whole, or never happened.** `vx machine attempt MACHINE -- ./upgrade.sh` runs one command in the running machine. If it ends with 0, all it did counts. If it fails, takes too long, or a server dies meanwhile, the machine goes on as it was before: its files, its programs, its database, its open connections. Callers wait meanwhile, and hear nothing of what never happened.
- **It moves without being copied.** `vx machine move`, or a server that is drained: the copy that stands by there goes on. Callers hear nothing for 0.25 s.
- **It can be had back as it was.** `vx machine capture MACHINE --at 3s --name before` makes a point of a moment that has passed, out of the last gigabyte of saves: that is [half a minute to a minute and a half](proof/results/2026-12-31-measured.md) with busy machines like these. The machine runs on. A machine started from that point knows what the original knew then, and nothing of later.
- **A server that is gone for good is replaced.** After five minutes a fourth one with room for it gets a copy in its place, while the machine runs.
- **Where protection is in the way it steps aside**: for a pause, a hibernation, a resize, a disk that is plugged or copied. It is back by itself.

## How it works

As soon as a machine has said something to the outside, it stands still, as a rule for 0.15 to 0.4 ms. Everything it is by then goes to a **keeper** on each of three servers: the memory that changed, its processors and devices, what its disks were told to write. What it said waits until two of the three have that save on their disks. While somebody talks to the machine that happens [450 to 860 times a second](proof/results/2026-12-31-measured.md), and ten times a second if nobody does.

![One save: a machine works out an answer, which is held back. It stands still for about 0.3 ms, and runs on. Each of three keepers writes the save down and flushes it. When the second one has it, the answer goes out.](proof/pictures/save.svg)

Six rules carry the promise. Behind each is a test that guards it.

1. **Two of three.** A save is confirmed once two keepers have it, and everything before it, flushed to their disks. ([`nothing_is_let_go_while_only_one_keeper_answers`](worker/vmm/src/vm/kept/saver/tests.rs))
2. **Hold back.** What a machine says goes out only after a save taken later is confirmed. That is true for its packets, its console and everything that leaves through virtax's own channel. ([`a_packet_waits_for_the_save_that_knows_of_it`](worker/vmm/src/vm/kept/net/tests.rs))
3. **One at a time.** A monitor runs a machine in a *term*. A keeper promises each term to one server, never one below, and from then on refuses the monitor of an older one. ([`no_order_of_events_loses_a_confirmed_save`](worker/keeper/src/rules/model.rs))
4. **Newest wins.** A server goes on with a machine once two keepers promised it a new term, from the newest save either of them has. ([`killed_at_random_the_machine_goes_on_from_all_it_ever_confirmed`](worker/keeper/tests/three.rs))
5. **Refused means over.** A monitor that is refused ends at once and lets nothing more out. ([`a_vmm_that_is_not_the_one_ends_at_once`](worker/vmm/src/vm/kept/saver/tests.rs))
6. **The volume stands still.** While a machine is protected, nothing is written to its virtax volumes. Its writes are in its saves. Only as protection ends are they written there, and only from a confirmed save. ([`a_vmm_killed_at_any_time_leaves_exact_saves`](worker/vmm/src/vm/kept/disk/tests.rs))

Why no confirmed save is ever lost: two of the three have it, and a new term needs two as well, so at least one keeper is among both. Once it had promised the new term it would have refused the save. So it had the save before, and says so as it promises.

**No clock is trusted, and no guess.** A server that says nothing for 250 ms is taken for dead. It may only be slow, or cut off, and nothing depends on that: the monitor on it gets no save confirmed any more, so nothing it says gets out, even to callers who still reach it. Once it reaches a keeper again it is refused, and ends. There is no lease that has to run out and nothing that has to be switched off first. A wrong guess costs a takeover, never an answer.

**One path, whatever failed.** If only the monitor died, the worker asks its own keeper for the machine. If the server died, a keeper on another one hears nothing any more and claims it. From there on it is the same: two promises, the newest save, and the machine goes on. A crash of all servers and an attempt that failed are no other case.

Of the 0.45 s after a server went down, [0.3 pass](proof/results/2026-12-31-measured.md) until a keeper has taken its silence for a failure and has its promises, 0.01 until virtax's control nodes agreed (up to 0.2 if the one that led them went down too), 0.03 until the machine runs on the other server, and the rest until its callers hear it again.

## What was hard

**Finding what changed, hundreds of times a second.** Stopping a machine costs little. Finding the pages it wrote costs a lot: KVM protects each page again after every look, and the next write to it is a fault, some 16 µs on a cloud server. With that a busy Postgres [kept 1% of its speed](proof/results/2026-12-29-watching-pages.md). So pages that are written all the time stay unprotected and are compared instead, until they were quiet for a while. While the machine stands still they are only copied, up to 32 MB of them, by its own idle processors too. They are compared, and packed to about a quarter, after it goes on ([`pages.rs`](worker/vmm/src/vm/kept/saver/pages.rs)).

**Not falling behind.** A program can change more than the keepers' disks take in. Saves then grew to 150 MB, and whoever waited for an answer waited three seconds behind them. Now the processors stand still, for a second at most, while more than 4 MB are on their way, and the faster a machine changes its memory, the sooner the next save is taken. The program is slowed down, and callers still get their answers ([`saver.rs`](worker/vmm/src/vm/kept/saver.rs)).

**Not stopping the devices.** virtax can save a machine by quieting its devices, which takes milliseconds. Here a network card and a disk served by the monitor itself shut within microseconds, at a point where nothing is half done. A read from the pool that is under way at that moment is noted by its place in the queue, and done again by whoever goes on ([`net.rs`](worker/vmm/src/vm/kept/net.rs), [`disk.rs`](worker/vmm/src/vm/kept/disk.rs)).

**Going on in milliseconds.** On each of the other two servers a second monitor stands by, fed every save by its keeper. It has the memory already. Going on takes it [7 ms, and 17 at most in 60 times](proof/results/2026-12-31-one-computer.txt). Larger machines were tried [on one computer](proof/results/2026-12-31-measured.md#how-soon-a-larger-machine-goes-on): one of 2 GB took 4 to 5 ms, one of 8 GB 5 to 106 ms in 14 of 15 times, and 0.6 s once ([`standby.rs`](worker/vmm/src/vm/kept/standby.rs)).

**That somebody goes on, and soon.** The six rules see to it that nobody goes on with something old. That somebody goes on at all, whoever else fails in the same second, took longer to get right. The server that gets the machine may die as it takes it. Two may ask at the same moment, and each get only one of the two promises that it needs. So a server first asks whether it would get its promises, and nothing changes until it would. If several would, they take turns, and one that first has to fetch a whole copy lets another that has everything go ahead ([`keeper.rs`](worker/keeper/src/keeper.rs)).

**Beginning, ending, changing hands.** The first copy of a machine's memory takes seconds. Then a single save closes the door behind it, and callers hear nothing for [10 to 60 ms](proof/results/2026-12-31-measured.md#as-protection-begins). The end is the delicate part: once a machine writes to its volumes itself, nobody may ever go on from an old save. So its last save is confirmed and written to the volumes, two keepers forget the machine, for good and on their disks, and only then does it write there itself. That, a move and a lost server's replacement may each be cut off at any point by a crash, or by one of the others. So each is agreed in the cluster's state first, and for every pair of them there is a rule which one waits. The worst pair is tried in every order of up to seven steps ([`ending_tests.rs`](cluster/src/apply/protect/ending_tests.rs)).

**Callers who wait, and callers who only listen.** After a long outage a caller's TCP may wait up to two more minutes before it sends again. So the callers' kernels are told that the way was broken and not crowded, as [RFC 6069](https://www.rfc-editor.org/rfc/rfc6069) has it, and most send at once ([`wake.rs`](worker/bin/src/work/wake.rs)). A caller that only listens is known to no new server, and what the machine sends it would be dropped there. So a machine's open connections are told to its other servers and to virtax's ingress nodes.

**Time.** A machine that goes on elsewhere must not see its clocks jump back, and KVM quietly ignores a clock set close to what it expects. So the offset itself is set. And a guest that was gone for long charged that time to whichever program had been running, which then got no processor for as long. Now its scheduler's clock stands still meanwhile, as in a computer that slept.

**An upgrade that can be undone.** Everything a machine says waits for a save anyway. So an attempt takes no save while its command runs, and nothing gets out. If the command ends with 0, one save takes in all it did. If not, the monitor ends like one that was killed, and the machine goes on from the save before. The hard part is whoever else wants a save meanwhile: a move, a stop, a keeper that is exchanged. One place decides for all of them ([`attempt.rs`](worker/vmm/src/vm/kept/saver/attempt.rs)).

**A moment that is past.** A keeper's journal already is a list of all saves, in order. So a keeper puts the old parts of it aside instead of writing over them, and has a second copy of the machine that lags behind by just as much. The machine as of any save in between is that copy with the saves up to that one laid on it. None of this may hold up a save, and none is needed to go on after a crash: if anything goes wrong with it, the past is dropped and begins anew ([`past.rs`](worker/keeper/src/store/past.rs)).

## How it was tested

[`proof/`](proof) has every script, and [`proof/results/`](proof/results) what came of it, a line for each round.

**On three servers, crashed for real.** Three cloud servers run virtax. A fourth has the pool and the public addresses, and a fifth, outside, talks to the machines and judges. A crash is `echo b > /proc/sysrq-trigger`: the kernel starts again at once, with no shutdown and nothing written that was not written yet. For "all three" it is done on all of them within the same millisecond. Two judges keep account of all the machines ever said, and compare:

- [`customer.py`](proof/customer.py) holds 20 connections to [`teller.py`](proof/teller.py), a program whose state is nowhere but in its memory. Each answer depends on every question before it. So a step taken back, a wrong answer, a restart, a closed connection and a silent one are all noticed. Two more connections only listen.
- [`bank.py`](proof/bank.py) moves money in a Postgres over 8 connections, and in the end looks for every commit it was told of. One transaction is opened before the crash and committed after it.

With the final build, by [`cut.sh`](proof/cut.sh), which can do each of them again:

| | Rounds | Callers heard nothing for: half of the times | 19 of 20 | At most |
|---|---|---|---|---|
| Nothing goes down: virtax itself is started again, on one server after the other | 4 | 0.09 s | 0.24 s | 0.28 s |
| Both machines are moved to other servers | 7 | 0.25 s | 0.53 s | 0.60 s |
| A machine is moved, and one of the two servers goes down in the same half second | 8 | 0.59 s | 1.56 s | 1.62 s |
| The monitor is killed, with 850 MB of the machine's memory in use | 8 | 0.88 s | 1.07 s | 1.14 s |
| The monitor is killed soon after the machine was started | 8 | 0.37 s | 0.45 s | 0.46 s |
| The monitor freezes for 4 s and wakes again | 4 | 0.42 s | 0.48 s | 0.48 s |
| Its server is cut off from the other two for 12 s, and lives on | 4 | 0.47 s | 0.59 s | 0.60 s |
| Its server goes down | 24 | 0.45 s | 0.62 s | 0.67 s |
| Its server goes down while something is attempted in both machines, for 4 s | 4 | 3.77 s | 3.90 s | 3.95 s |
| Its server goes down, and the next one in line cannot start any machine | 4 | 10.4 s | 10.6 s | 10.7 s |
| Its server goes down, and then the next one | 4 | 27.2 s | 31.4 s | 31.5 s |
| All three servers go down at once | 8 | 37.4 s | 41.3 s | 41.4 s |
| All three go down, and the one with the pool and the public addresses | 4 | 38.5 s | 41.8 s | 41.9 s |

That is until the first caller hears something again. The others followed within a quarter of a second, except in one round: there the last one waited 53 s instead of 31, until its own TCP tried again. With two servers gone a machine waits until one of them has booted, and most of those seconds are Ubuntu's own: it starts the first program of virtax [21 s after its kernel](proof/results/2026-12-31-measured.md#where-the-time-goes-when-a-server-goes-down).

**More of it on the same servers** is [in `proof/`](proof/README.md#what-came-of-it): other machines, a Debian that boots by its own firmware and a Postgres on four processors; a program that writes as fast as it can, and looks at every byte before it writes it again; twelve protected machines on the server that goes down; disks that forget what was not flushed; what the three keepers have after all servers crashed, page by page; a whole web application behind virtax's own HTTPS; the server with the pool alone.

In all these rounds, 198 of them, the judges checked 24.6 million answers and 1.4 million commits. None was forgotten, none was wrong, and no connection to a machine closed.

**Thousands of times, on one computer.** [`proof/lab.sh`](proof/lab.sh) runs four servers as programs beside each other. Each has its keeper, its monitors, and a disk of its own that forgets what was not flushed and tears what was just being written. Again and again every program of one, several or all of them is killed in one instant: at any moment of an ordinary run, while the machine is going on after the cut before, and at each step of giving it another keeper. One TCP connection stays open from the first cut to the last. The guest checks its memory, its disk and its clocks all the time. Every 200 cuts the three copies of it are compared, page by page. And after each save 256 pages of the running machine are looked at again, whether the next save knows of every one that changed. The final build went through [26,645 cuts of whole servers](proof/results/2026-12-31-lab.jsonl), 8,711 of them of three or all four at once, 26,968 takeovers, 530,000 answers and 278 million such pages, and nothing was wrong.

Does the lab see anything at all? [Six mistakes](proof/mistakes) were put back in, one at a time: a keeper that answers before it flushed, one that is enough, half a save taken for a whole one. That last one it missed at first, twice, in nearly a thousand cuts, because hardly a cut came in the middle of a write. Since that was changed it noticed each of them, after 1 to 23 cuts.

**Every order of events.** What a keeper does with a message is decided by [a few small functions](worker/keeper/src/rules.rs). [A model](worker/keeper/src/rules/model.rs) runs these very functions, not a copy of them, through every order in which three keepers, monitors, claims, lost and late messages and crashes can meet: [81 million states](proof/results/2026-12-31-model.txt), in ten runs of up to three terms with up to two saves in each, some with a keeper that is exchanged meanwhile, or with protection that ends. Twenty-one mistakes are put in on purpose, one at a time, and each is found. The model shows that nothing is lost, not that somebody goes on: for that there are the lab and the servers.

**Power cuts in the middle of writing.** The keeper's files are on a simulated disk whose power goes after any number of writes ([`cuts.rs`](worker/keeper/src/store/cuts.rs)). Each sector written since the last flush is then found as it was after any of those writes, or before all of them. 10,240 cuts, and what is read back is always exactly one whole save, and none that was confirmed is missing.

## What it costs

In short: an answer comes about a millisecond later, a whole web application does between a quarter and a half of the work, and up to three times the machine's memory is needed on top of its own.

Every answer waits until two servers have the save that knows of it. On these servers that is 0.8 ms more for a single caller, and 1.2 ms with twenty at once. Whoever asks one small question after the other pays it each time. Work inside the machine hardly notices. Measured by [`cost.sh`](proof/cost.sh) from outside, through virtax's ingress; each figure is the middle one of three to six runs. The machines have one processor and 1 GB of memory, and the keepers write to a local NVMe disk in each server:

| | Without protection | Protected |
|---|---|---|
| One caller asks `teller.py`, again and again | 3,632 answers a second, 0.27 ms each | 882 a second, 1.07 ms each |
| Twenty callers do | 12,591 a second, 1.5 ms | 6,730 a second, 2.7 ms |
| One client moves money in Postgres, five questions for each transaction | 614 a second, 1.6 ms | 145 a second, 6.5 ms |
| Eight clients do | 1,519 a second, 5.1 ms | 371 a second, 19.8 ms |
| `pgbench` inside the machine, eight clients | 1,646 a second | 1,671 a second |

Inside, nobody waits for a save. So `pgbench`'s machine is saved some 95 times a second and not up to 860, and stands still for 4% of the time.

A whole application pays more. This is Gitea, a program in Go, with its Postgres in the same machine (two processors, 2 GB), asked for whole pages by [`app.sh`](proof/app.sh):

| | Without protection | Protected |
|---|---|---|
| One caller opens a list of issues, again and again | 30.4 pages a second, 30 ms each | 14.7 a second, 64 ms each |
| One caller writes comments | 14.8 a second, 62 ms | 6.4 a second, 142 ms |
| Eight callers open the list of issues | 39.2 a second, 209 ms | 14.4 a second, 543 ms |

So a page takes twice as long for one caller, and with eight at once the machine does 28 to 40% of the work, depending on the page. Waiting for two servers is the smaller part of that. To make one page this program writes to megabytes of its memory, most of it used once and thrown away, and all of that has to be found and sent.

The worst that can be asked of protection is a program that writes the same memory over and over, as fast as it can ([`heavy.sh`](proof/heavy.sh)). It is slowed down to what the keepers' disks take in: some 100 MB a second on ours instead of 3,000, if what it writes cannot be packed. Others who talk to that machine meanwhile get most answers after 1 to 40 ms, and waited 0.3 s at most. In a machine whose four processors all do nothing else it was [0.9 s](proof/results/2026-12-31-four-processors.txt), and some transactions of five questions took two seconds. A `vacuum full` of Postgres kept its clients waiting for 0.5 to 1.2 s, where it was 0.2 to 1.0 without protection.

[The servers work for it too](proof/results/2026-12-31-measured.md): a machine as busy as these takes 0.1 to 0.8 of a processor more where it runs, and 0.2 to 0.9 of one on each of the three for its keeper and its copy; one that nobody talks to, a tenth on each. On its own server the machine needs up to as much memory again, for the pages it writes, and on each of the other two all of it once more, where the copy stands by. Each keeper's disk holds its memory and what it wrote, both twice, and its last one to two gigabytes of saves; without the past (`--past-mb 0`) that is once, and 256 MB. So protect what has to survive, not everything.

Our servers are virtual machines themselves (4 processors each), where every fault and every exit of a guest costs several times what it does on a real computer. There it should cost less. We had none to measure it on.

## What it does not do

- **Connections a machine opened itself to the outside are lost in a crash** when another server goes on with it: they left under the old server's address. A move carries them along. Those that callers opened to it stay in both.
- **It needs three servers, each with room for all of the machine's memory, and two of them to go on.** With one left, a machine waits until a second is back. If the disks of two are lost for good, so are its saves. virtax's own control nodes need a majority too, and no other takes the place of a lost one by itself: that is for whoever runs the cluster to do.
- **It does not save a program from its own bugs.** If the program in a machine crashes, the crash is in its saves too. This is about monitors, servers and power.
- **Volumes are as safe as virtax's pool.** They stay there, as ever. While the pool's server is away a machine runs on, and only a read that needs the pool waits until it is back. If the pool is lost for good, so are they.
- **Now and then callers wait longer.** Nothing is lost or wrong in any of these cases, and the machine comes back by itself:
  - A second server goes down while the first is still starting. virtax's own control nodes have no majority then, and nothing goes on until the first one's runs and they have agreed on a leader: 1.5 to 16 s.
  - A program writes more than the keepers' disks take in, and just then a server goes down: up to 1.3 s.
  - Only the monitor of a machine with much memory dies. No copy stands by where a machine runs, so the next monitor there reads its memory first, about 0.6 s for each GB in use.
  - A machine is being moved, and in the few milliseconds of the takeover one of the two servers goes down: up to 3 s. If the one that takes it freezes there, up to 5 s.
  - The next server cannot start the machine: ten seconds, then it is the third one's turn.
- **Callers who come by name, through virtax's own HTTPS,** [wait longer after all servers crashed](proof/results/2026-12-31-measured.md#callers-who-come-by-name). When the machine's server went down, pages of a web application took 1.1 s at most. When all three did, they came after 55 s and not after 37, as only callers of a public port are woken, and who opened a new connection meanwhile could get an error from virtax's proxy after 10 s. If the server with that proxy goes down, the connections that end there are closed.
- **A connection opened in the last 100 ms before a crash may be unknown to the other servers.** A caller who only listens on it hears nothing until it says something itself.
- **An attempt reaches nobody outside while it runs**, so what it needs is fetched before. Its callers wait for as long as it takes: 30 s unless told otherwise, 120 s at most. It may change 1 GB in all, and write 512 MB to each disk. If a server dies just as the command ends, `vx` may not learn which of the two it was, and says so (exit code 125): the machine has all of it or nothing. It needs virtax's init in the machine, so one that boots by its own firmware has no attempts.
- **For a pause, a hibernation, a resize, and while a disk is plugged or copied, a machine is not protected.** Protection steps aside before, and ten seconds after it begins again, with a full copy. A crash in between is one as without it.
- **A keeper with less than 1 GB free on its disk takes in no more.** If that happens to two of the three, callers wait until there is room. With less than 2 GB it drops the past, which also begins anew whenever a keeper starts again, so after a power cut too. One whose files of a machine cannot be read takes no part in that machine any more until somebody removes them: it cannot know what it promised.
- **`vx machine exec` and logs being followed end** when another server goes on, and have to be asked for again. Space that a machine's files give up goes back to the pool only after protection, and memory it does not use to its server too.
- **The second in which protection ends is the weakest.** If the machine's server dies while its writes go back to its volumes, the machine waits until that server is back. If instead a second keeper is down just then and the third one is cut off, it may stop, and has to be started by hand. Its volumes have everything that was confirmed.
- **It was tried on x86-64 with Intel processors only.** The code for arm64 compiles, and 625 tests of virtax's other parts passed there in an emulator. Protection itself has never run on it.
- **What goes to the keepers is not encrypted.** They only talk to whoever proves to have the cluster's node key, but a machine's memory crosses the servers' network in clear, as its disks do on the way to virtax's pool.

## Try it

**On one Linux computer** with KVM (x86-64, `sudo`, Rust and a C compiler), without a cluster. The guest's kernel is fetched from virtax's own release 0.1.27, and its checksum compared:

```sh
proof/here.sh            # kills the monitors of two machines 30 and 60 times while a connection to each stays open: 9 minutes
proof/lab.sh 200         # four servers on this computer, and 200 crashes: 6 minutes (needs the kernel's module nbd)
proof/lab.sh mistake     # the same with each of the mistakes put back in, one after the other
```

**On three servers.** Set up a virtax 0.1.27 cluster with three workers as [its guide says](https://docs.virtax.dev/setup/install), then stop its machines and put these programs in the place of its own:

```sh
proof/install.sh cluster.toml        # builds, copies, and starts a keeper on each worker
target/quick/vx machine protect MACHINE --wait
```

The script also has the control nodes choose another leader after 0.1 s of silence instead of a second, so that a takeover does not wait for them. [`proof/README.md`](proof/README.md) leads from there to the crashes. Only on servers that nothing else runs on.

## What is new, and where

Everything below was made during the hackathon, from 29 December 2026 on. All else is virtax 0.1.27 as it was; [its own README](README.virtax.md) is kept.

| Part | What it does | Lines | Lines of tests |
|---|---|---|---|
| [`worker/keeper`](worker/keeper) | The keeper: journal, promises, claims, noticing a silent server, the past | 8,242 | 6,862 |
| [`worker/vmm`](worker/vmm/src/vm/kept) | In the monitor: finding what changed, the net and the disk that shut within microseconds, holding back, going on from a save, standing by, attempts | 12,021 | 12,427 |
| [`worker/bin`](worker/bin/src/work/protect.rs) | In the worker: protecting, taking over, moving, open connections, waking callers | 5,397 | 3,632 |
| [`cluster`](cluster/src/apply/protect.rs) | In the cluster's state: who keeps a machine, in which term, who takes a lost one's place, and what is refused meanwhile | 1,461 | 1,921 |
| `vx`, the API, the SDKs, the ingress | `vx machine protect`, `unprotect`, `move`, `attempt` and `capture --at`, and what `vx machine get` says | 1,023 | 826 |
| Storage server, images, installer | What they needed for it: disks that are opened ahead for whoever goes on, a storage server that starts again sooner after a power cut | 239 | 130 |
| [`proof`](proof) | The judges, the crashes and the lab's scripts | 1,338 | |

**To read it in twenty minutes**, the lines that carry the promise, in this order:

1. [`rules.rs`](worker/keeper/src/rules.rs), all 228 lines of it: when a save is confirmed, whom a keeper promises what, and which save a server goes on from.
2. [`saver.rs`](worker/vmm/src/vm/kept/saver.rs), `Taker::take`: one save, from the moment the machine stands still to the frame that goes to the keepers.
3. [`gate.rs`](worker/vmm/src/vm/kept/gate.rs), the two traits at its top: how a device is shut in the middle of its work, sealed, and when it lets go of what it held back.
4. [`links.rs`](worker/vmm/src/vm/kept/saver/links.rs), `Links::moves_on`: two keepers said that they have it, and only then anything goes out.
5. [`journal.rs`](worker/keeper/src/store/journal.rs), `Journal::write`, and [`store.rs`](worker/keeper/src/store.rs), `Store::read`: a save goes to the disk in one write that returns once it is there for good, and what is read back after a power cut.
6. [`protect.rs`](worker/bin/src/work/protect.rs), `Shared::gone`: a server fell silent, and another one goes on with its machine.
7. [`model.rs`](worker/keeper/src/rules/model.rs): the same rules in every order of events, and the mistakes put in on purpose.

The kernel module, the guest's kernel, the storage format and the network's eBPF programs are virtax's, unchanged. Nothing has to be installed in a machine, and its programs do not know that they are protected.

One fault of virtax itself turned up in the long runs and is fixed here: a storage thread could come to wait for its own end, and panicked ([`workers.rs`](worker/storage/src/vhost/workers.rs)).

virtax's licences hold for all of it, for the new files as for those around them ([`LICENSE`](LICENSE)).

## Before this

Holding back what a machine says until its state is safe elsewhere is from [Remus](https://www.usenix.org/legacy/event/nsdi08/tech/full_papers/cully/cully.pdf) (2008): up to forty saves a second, to one other server, against the failure of one. KeyKOS wrote a whole system's state to disk every few minutes in the 1980s and went on from it after a power cut. This puts the two together: with three keepers that vote, inside a system that has its own storage, network and cluster, and ten to twenty times as often.
