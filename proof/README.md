# How it was tried

Every script here says at its top what it does and what it takes. This is the way through them; what came of it is in the [README](../README.md#how-it-was-tested), and every single round in [`results/`](results).

**On one Linux computer**, without a cluster (x86-64 with KVM, `sudo`, Rust and a C compiler). Start here:

| | |
|---|---|
| [`here.sh`](here.sh) | The monitors of two machines are killed again and again, while a connection to each stays open |
| [`lab.sh`](lab.sh) | Four servers as programs beside each other, and all of them, or one, or two, killed at one instant: as often as you like, on disks that forget what was not flushed |
| [`lab.sh mistake`](mistakes) | The same with a mistake put back in: the lab has to notice it |

**On a virtax cluster** with three workers that nothing else runs on, and one more server for the ingress and the pool. `install.sh` runs where this repository is built, everything else on a computer outside the three:

| | |
|---|---|
| [`install.sh`](install.sh) | Puts the programs on the servers, and starts a keeper on each worker |
| [`setup.sh`](setup.sh) | Makes the two machines that are judged: one with [`teller.py`](teller.py), one with a Postgres |
| [`cut.sh`](cut.sh) | One kind of failure, as many rounds as you like. Fifteen kinds, each explained at its top |
| [`series.sh`](series.sh), [`table.sh`](table.sh) | Every kind in turn, again and again, and a table of what came out |
| [`rewriter.sh`](rewriter.sh) | Failures while a program in the machine, [`rewriter.py`](rewriter.py), writes the same memory over and over and looks at every byte |
| [`many.sh`](many.sh) | A server with twelve protected machines goes down |
| [`strict-disk.sh`](strict-disk.sh) | Puts what the servers keep on disks that forget what was not flushed, or on one that lies about it |
| [`compare.sh`](compare.sh) | What three keepers have after a power cut, page by page |
| [`meanwhile.sh`](meanwhile.sh) | All that can be done to a machine, done to a protected one: moved, paused, resized, its disks copied |
| [`past.sh`](past.sh) | Machines started from moments that have passed, and whether they know what was known then ([`past.py`](past.py)) |

**The judges** talk to the machines from outside and hold them to every answer: [`customer.py`](customer.py) asks the teller, [`bank.py`](bank.py) moves money in the Postgres.

**What it costs**: [`cost.sh`](cost.sh) with the same two machines, [`app.sh`](app.sh) with a whole application (Gitea and its Postgres, [`app.inside.sh`](app.inside.sh), asked by [`pages.py`](pages.py)), and [`heavy.sh`](heavy.sh) with a program that writes as fast as it can.
