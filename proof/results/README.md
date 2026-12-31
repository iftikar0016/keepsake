# What was run, and how it ended

What the scripts in [`proof/`](..) wrote, one line for each round. Those of `cut.sh` say what was cut (`how`), whether anything was wrong (`failed`, 0 for no), who had the machine before and after, and what the two judges counted. The others have fields of their own. The files were given their names by hand. Only those of 31 December are of the final build; the first ones are of builds that were still being worked on.

| File | What | Rounds | Failed |
|---|---|---|---|
| `2026-12-31-final.jsonl` | **The final build**: every kind of failure, again and again (`series.sh`) | 83 | 0 |
| `2026-12-31-moving.jsonl` | The final build: servers cut as machines move to them, drained servers, a lost server replaced | 8 | 0 |
| `2026-12-31-apart.jsonl` | The final build: protection ends while a keeper is out of reach (`meanwhile.sh apart`) | 6 | 0 |
| `2026-12-31-meanwhile.jsonl` | The final build: all that is done to a protected machine (`meanwhile.sh`) | 12 | 0 |
| `2026-12-31-past.jsonl` | The final build: machines started from moments that had passed (`past.sh`) | 1 | 0 |
| `2026-12-31-compared.txt` | The final build: what three keepers have after all servers crashed, page by page (`compare.sh`): three rounds of two machines | 6 | 0 |
| `2026-12-31-many.jsonl` | The final build: twelve protected machines on one server (`many.sh`) | 6 | 0 |
| `2026-12-31-strict-disks.jsonl` | The final build, on disks that forget what was not flushed (`strict-disk.sh`) | 12 | 0 |
| `2026-12-31-larger-machines.jsonl` | The final build, with a Debian that boots by its own firmware and a Postgres with four processors. The first line, the only one that failed, is no round: Debian was still starting, and nobody could talk to it before the cut either (`cut.sh` waits for that since) | 20 | 0 |
| `2026-12-31-behind.jsonl` | The final build: a server goes down while another one is still getting its copy | 5 | 0 |
| `2026-12-31-behind-before.jsonl` | The same with the build before, in which the one that was still getting its copy went first | 5 | 0 |
| `2026-12-31-rewriter.jsonl` | The final build, while a program in the machine writes the same memory over and over (`rewriter.sh`) | 22 | 0 |
| `2026-12-31-monitor.jsonl` | The final build: monitors killed of machines that were started a moment before, and so had little memory in use | 8 | 0 |
| `2026-12-31-pool.jsonl` | The final build: only the server with the pool and the public addresses goes down | 4 | 0 |
| `2026-12-31-by-name.jsonl` | The final build, with callers who come through virtax's own TLS on the ingress node. The one that failed had to: there that node went down too, and the connections that ended in it were closed. Nothing was forgotten or wrong | 6 | 1 |
| `2026-12-31-one-computer.txt` | What `here.sh` and `lab.sh 200` say, run in a new clone on a server with four processors | | |
| `2026-12-31-model.txt` | What the model of the keepers' rules looked at | | |
| `2026-12-31-measured.md` | Single measurements: what one save takes, how much of the servers' processors, where the time of a takeover goes, a vacuum | | |
| `2026-12-31-cost.jsonl`, `2026-12-31-app.jsonl`, `2026-12-31-heavy.jsonl` | What protection costs with the final build: the two test machines, a whole application, a program that writes as fast as it can | | |
| `2026-12-31-pgbench.jsonl` | The last row of `cost.sh` once more, for longer, once the database's tables were in memory: before that each run was faster than the one before, with protection or without. `cost.sh` waits for that since | | |
| `2026-12-31-four-processors.txt` | A program on each of four processors writes as fast as it can, while clients outside use the same machine's Postgres | | |
| `2026-12-31-lab.jsonl` | The final build in the lab (`lab.sh`): 26,645 cuts of whole servers in seven runs. Then each mistake put back in, whose line has to say how it failed, and does | 7 runs | 0 |
| `2026-12-30-app.jsonl`, `2026-12-30-cost-packed.jsonl`, `2026-12-30-cost.jsonl` | The same of builds before: a whole application; the two test machines after saves were packed, and before | | |
| `2026-12-30-attempts.jsonl` | Servers cut while an attempt runs or just as it ends: its eight files are all there or none, as the attempt itself said | 6 | 0 |
| `2026-12-30-evening.jsonl`, `…-strict-disks-4.jsonl`, `…-larger-machines-3.jsonl` | The build of that evening: moves, attempts, restarts, a lost server; disks that forget; larger machines | 18, 17, 17 | 0 |
| `2026-12-30-many.jsonl` | The same build: twelve protected machines on one server that went down, or all servers | 6 | 0 |
| `2026-12-30-moving.jsonl`, `2026-12-30-stuck.jsonl` | The first builds that moved machines, replaced a lost server and noticed a monitor that is stuck | 16, 5 | 0 |
| `2026-12-30-past-before.jsonl` | **A fault as it was found**: 9 of 20 moments that were asked for one after the other could not be had | 1 | 1 |
| `2026-12-30-apart-before.jsonl` | **Two more**: callers heard nothing for up to 2.6 s as protection ended. The first five lines are from before the first was mended | 11 | 0 |
| `2026-12-30-lab.jsonl`, `2026-12-30-lab-2.jsonl` | The lab as it grew, with three and with four servers. A mistake's line ends with what gave it away. Two lines of `half-written` have nothing there: it was not noticed until cuts came in the middle of a write as well. Five runs without a mistake failed for faults of the lab itself, in its disks or its judgement, mended in the commits right after | | |
| `2026-12-30-final.jsonl` | The last build before moves, the past and attempts | 84 | 0 |
| `2026-12-30-other-machines.jsonl`, `…-larger-machines-2.jsonl` | The same build with other machines. The fault they found is in the commit before | 8, 11 | 0 |
| `2026-12-30-strict-disks-3.jsonl`, `2026-12-29-strict-disks*.jsonl` | Disks that forget | 17, 7 | 0 |
| `2026-12-29-lying-disks.jsonl` | The control: a disk that says it flushed and did not. It has to fail, and does | 1 | 1 |
| [`2026-12-29-watching-pages.md`](2026-12-29-watching-pages.md) | **The first measurement of all**: what it costs to find the pages a machine wrote | | |
| `2026-12-29-compared.txt` | What three keepers had, page by page | 6 | 0 |
| `first.jsonl`, the others of 29 and 30 December | Builds on the way | 85 | 0 |
