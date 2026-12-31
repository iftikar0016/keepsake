# Can a machine be saved a hundred times a second?

The first thing that was measured, on 29 December, before anything else was built: what it costs to find the pages a machine wrote since the save before. Postgres (`pgbench`, 8 clients) in a virtax machine with one processor and 1 GB, on a virtual server of Google's (n2-standard-8), so KVM runs inside KVM. One run of about 5 s for each figure, held against runs without saves just before and after it, which came to about 1,900 transactions a second. Nothing was sent to anybody yet.

| How | Every 10 ms | Every 20 ms | Every 25 ms | Every 50 ms |
|---|---|---|---|---|
| Only stopping the machine | 104% | | | |
| Every page that was written is watched again, as virtax does for its own captures | 1% | 1% | | 10% |
| Pages that are written all the time are left unwatched and compared | 36% | 48% | | 66% |
| The same inside the monitor, with KVM's own log and four threads | 60% | 68% | 79% | 81% |
| and with six threads | 66% | | | |

- **All of the cost is in watching pages again.** Each page's next write is a fault then, of about 16 µs here. Stopping the machine costs 30 to 50 µs.
- A page that did not change for 32 saves is watched again. Fewer (8) means more faults, many more (128) more to compare.
- A save every 10 ms carries 220 to 250 KB of changes.

The code of this experiment is the first commit of the branch. What came of it is in [`pages.rs`](../../worker/vmm/src/vm/kept/saver/pages.rs).
