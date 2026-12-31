# How it was tried

Every script here says at its top what it does and what it takes. This is the way through them, and [what came of it](#what-came-of-it).

**On one Linux computer**, without a cluster (x86-64 with KVM, `sudo`, Rust and a C compiler). Start here:

| | |
|---|---|
| [`here.sh`](here.sh) | The monitors of two machines are killed again and again, while a connection to each stays open |
| [`lab.sh`](lab.sh) | Four servers as programs beside each other, and all of them, or one, or two, killed at one instant: as often as you like, on disks that forget what was not flushed |
| [`lab.sh mistake`](mistakes) | The same with a mistake put back in: the lab has to notice it |

**On a virtax cluster** with three workers that nothing else runs on, and one more server for the ingress and the pool. `install.sh` runs where this repository is built, everything else on a computer outside the three.

Two machines are judged. In "memory" runs [`teller.py`](teller.py), a small bank clerk whose books are nowhere but in its memory, and in "bank" a Postgres. **The judges** talk to them from outside and hold them to every answer: [`customer.py`](customer.py) asks the teller, [`bank.py`](bank.py) moves money in the Postgres.

| | |
|---|---|
| [`install.sh`](install.sh) | Puts the programs on the servers, and starts a keeper on each worker |
| [`setup.sh`](setup.sh) | Makes the two machines |
| [`cut.sh`](cut.sh) | One kind of failure, as many rounds as you like. Sixteen kinds, each explained at its top |
| [`series.sh`](series.sh), [`table.sh`](table.sh) | Twelve of the kinds in turn, again and again, and a table of what came out |
| [`rewriter.sh`](rewriter.sh) | Failures while a program in the machine, [`rewriter.py`](rewriter.py), writes the same memory over and over and looks at every byte |
| [`many.sh`](many.sh) | A server with twelve protected machines goes down |
| [`strict-disk.sh`](strict-disk.sh) | Puts what the servers keep on disks that forget what was not flushed, or on one that lies about it |
| [`compare.sh`](compare.sh) | What three keepers have after all servers crashed, page by page |
| [`meanwhile.sh`](meanwhile.sh) | All that can be done to a machine, done to a protected one: moved, paused, resized, its disks copied |
| [`past.sh`](past.sh) | Machines started from moments that have passed, and whether they know what was known then ([`past.py`](past.py)) |

**What it costs**: [`cost.sh`](cost.sh) with the same two machines, [`app.sh`](app.sh) with a whole application (Gitea and its Postgres, [`app.inside.sh`](app.inside.sh), asked by [`pages.py`](pages.py)), and [`heavy.sh`](heavy.sh) with a program that writes as fast as it can.

## What came of it

Each round is a line in [`results/`](results), those of builds on the way too. This is the final build. The table of every kind of failure is in the [README](../README.md#how-it-was-tested).

| | Rounds | |
|---|---|---|
| **Other machines**: a Debian that boots by its own firmware and knows nothing of virtax, and a Postgres on four processors with two disks | 20 | of twelve kinds |
| **A program that writes as fast as it can**, the same 20 to 400 MB over and over, and looks at every byte before it writes it again ([`rewriter.py`](rewriter.py)) | 22 | a save that lacks a page, or has one of another moment, gives itself away there. Every byte was right |
| **All else that is done to a machine**: its server drained, a lost server replaced (after 20 seconds here and not after five minutes), a pause, a hibernation, a resize, disks plugged and copied, protection ended while a keeper is out of reach ([`meanwhile.sh`](meanwhile.sh)) | 26 | callers heard nothing for 0.03 to 0.7 s, and for 1 s while the machine was paused or hibernated |
| **A dozen at once**: a server that runs up to twelve protected machines goes down, or all three do ([`many.sh`](many.sh)) | 6 | 72 of 72 were well. With one server down the first is heard again after 0.5 s, the last after 1 s |
| **Disks that forget**: a cloud's disk never loses what was written and not flushed, a real one may ([`strict-disk.sh`](strict-disk.sh)) | 12 | in 7 all three servers went down. As a control: with a disk that says it flushed and did not, the judges fail the round |
| **Page by page**: what the three keepers have of the newest save after a crash of all servers under load, of memory, state and disk ([`compare.sh`](compare.sh)) | 3 | not one page differed |
| **The past**: 20 moments that were asked for after they had passed ([`past.sh`](past.sh)) | 1 | all 20 were as the machine had been then |
| **A second server goes down while the first one still gets its copies back** | 5 | 1.5 to 6.8 s, until virtax's control nodes had a majority again |
| **Callers who come by name**, through virtax's own TLS on the ingress node, and pages of a whole web application over HTTPS | 8 | [0.3 to 1.1 s](results/2026-12-31-measured.md#callers-who-come-by-name) when a server went down, 53 to 55 s when all three did |
| **Only the server with the pool** and the public addresses goes down | 4 | the machines run on where they are, and nobody reaches them until it is back: 27 to 55 s, as the callers' TCP tries again |

In all of them and those of the README's table, 198 rounds, the judges checked 24.6 million answers and 1.4 million commits. None was forgotten, none was wrong, and no connection closed but those that ended in a server that went down itself, the one with virtax's TLS. Two more rounds do not count: in one the Debian had not started yet when its server went down, and nobody was connected; in the other `vx` could not tell whether a machine had been moved, and nothing was cut off.

**What all that found.** Once it all worked, every part was read again from the start, only to look for what could go wrong. That found 30 faults, the worst of which could have lost a confirmed save in a power cut. The long runs found what no reader sees. A server that had restarted lost sight of the copy of a machine that was running, and that one later wrote old pages over the new ones. A Debian whose firmware writes a gigabyte at once was silent to its keepers for a second and taken for dead. Now and then a machine stood still for ten seconds because two servers had asked for it in the same instant. All of these are mended, and most have a test that fails without it.
