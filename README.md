# raft-sim

**A Raft key-value store, and a deterministic simulator that tries to break it.** The network, the clocks, crashes and the clients all come from one seed, so every failure replays exactly, in Node or in the browser. Plain JavaScript, no dependencies.

**[Live demo: watch a run, break the cluster, replay a caught bug](https://novaimario.github.io/raft-sim/)**

[![Test, fuzz and deploy](https://github.com/NovaIMario/raft-sim/actions/workflows/pages.yml/badge.svg)](https://github.com/NovaIMario/raft-sim/actions/workflows/pages.yml)

![The simulator replaying a stale-read bug: the cluster, the event feed, every server's log and the clients' operations, with the read that no valid order explains flagged in red](docs/hero.png)

## What it does

- **Raft** ([`js/raft.js`](js/raft.js)): leader election, log replication and snapshots, following the Raft paper. It also has the extensions from Ongaro's thesis that production systems use: PreVote and CheckQuorum against disruptive servers, fast log backtracking, client sessions so a retried request takes effect once, and ReadIndex for linearizable reads that don't go through the log. Each server is a deterministic state machine: it never reads a clock or a random number generator, and it reaches the network and the disk only through the simulator.
- **Deterministic simulation** ([`js/sim.js`](js/sim.js)), after FoundationDB. One seed drives every source of nondeterminism through separate random streams: message delays, loss, duplication and reordering, timers, crashes, clock skew and client think time. Events run in order of (time, class, sequence number), so ties break the same way every time. The same seed gives the same run, bit for bit.
- **A nemesis** ([`js/nemesis.js`](js/nemesis.js)) that partitions the network (including a bridge server both halves can reach), cuts off the leader, crashes servers and restarts them from disk, bounces them, makes the network lossy and skews clocks. Faults are plain data, so a schedule can be saved, edited and shrunk.
- **Swarm testing** ([`js/swarm.js`](js/swarm.js)): each seed draws its own setup. That covers 3 or 5 servers, network quality, which faults may happen, which Raft features are on, and whether BUGGIFY crash points fire. BUGGIFY points crash a server at chosen spots in its code: just after it grants a vote, or just after a leader appends an entry.
- **Checks.** An observer that sees every server at once ([`js/observer.js`](js/observer.js)) checks Raft's safety properties at every step: election safety, leader completeness, log matching, and state machine safety, including snapshot contents. After the run, the clients' history is checked for **linearizability** ([`js/linear.js`](js/linear.js)). That uses Wing and Gong's search with Lowe's memoisation, the algorithm behind Porcupine and Knossos, one key at a time. Operations a client gave up on may count as done or not done. Once every fault is repaired, the cluster must serve requests again (liveness).
- **Shrinking** ([`js/shrink.js`](js/shrink.js)). A failing run is cut down by delta debugging (ddmin) over its fault schedule. Then it is ended soon after the failure and its setup simplified, and each change is kept only if the same check still fails.
- **A visualiser** ([`index.html`](index.html), [`js/view.js`](js/view.js), [`js/app.js`](js/app.js)) that steps the same simulator in the browser. It shows messages on the wire, roles and terms, every server's log with commit points, the clients' operations on a timeline, and an event feed in plain English. You can crash servers and split the network mid-run, scrub back and forth (the run replays exactly), and replay the shrunk repro of each bug.

## Results

From [`scripts/sweep.mjs`](scripts/sweep.mjs), stored in [`data/results.json`](data/results.json).

**The correct implementation:** 1,000 swarm seeds, **0 violations.** That covers 3.3 simulated hours and 7.7 million events. 384,295 client operations were checked for linearizability, plus 609 indeterminate ones. The runs survived 9,628 crashes and 20,187 elections, at about 14 ms per run. Every night, CI runs 3,000 seeds nobody has tried before.

**Six injected bugs**, each a real mistake that breaks one of Raft's guarantees, each run through 5,000 swarm seeds:

| Bug | Seeds that catch it | First seed | Caught by | Shrunk repro |
|---|---:|---:|---|---|
| Stale reads: the leader skips ReadIndex (`staleReads`) | 767 | 13 | linearizability | 9 faults → 3, 7.4 s |
| Retried requests applied twice (`noDedup`) | 4,402 | 1 | linearizability | 9 faults → 0, 1.3 s (lost and slow messages are enough) |
| The vote is not saved to disk (`forgetVote`) | 41 | 45 | election safety | 13 faults → 0, 0.6 s (one BUGGIFY crash just after a vote) |
| Votes skip the log check (`noLogCheck`) | 2,447 | 2 | leader completeness, state machine safety | 9 faults → 0, 1.9 s |
| Commit by counting replicas, Figure 8 (`commitOldTerms`) | 3 | 2,170 | leader completeness | 10 faults → 4, 3.4 s |
| Truncating entries that match (`truncateOnAppend`) | 4,201 | 1 | leader completeness, liveness, state machine safety | 10 faults → 0, 12 s |

The pinned seeds and the shrunk repros are regression tests ([`test/bugs.test.js`](test/bugs.test.js)). Each repro must still fail the same way, at the same simulated millisecond, and must pass with its bug switched off.

### Three bugs were hard to catch with a fixed mix of faults

Over 5,000 seeds, one fixed configuration with every feature on never caught the forgotten vote or the Figure 8 bug, and caught stale reads 165 times. Swarm testing caught them 41, 3 and 767 times. Each needs something a fixed mix rarely produces:

- **Stale reads** need a leader whose copy of the data is behind: one deposed without noticing, or one just elected that hasn't caught up. CheckQuorum makes a cut-off leader step down within one election timeout, which closes the first window quickly. Of the 767 seeds that caught the bug, 38% ran without CheckQuorum, against 25% of all seeds. None ran without ReadIndex, because then reads go through the log and never reach the bug.
- **The forgotten vote** needs a crash in the few milliseconds between granting a vote and the end of that election, and random crashes almost never land there. All 41 seeds that caught it had BUGGIFY's after-vote crash armed, against 35% of all seeds.
- **The Figure 8 bug** needs a new leader to commit an older entry by counting replicas. But a new leader's no-op entry travels in the same message as the older entries, so they commit through it the safe way. The injected bug leaves the no-op out, as the paper's figure does.

Swarm testing, which switches features off in some runs, and BUGGIFY, which crashes servers at the worst moments, found all three. The Figure 8 bug is still rare, though, and 3 catches are too few to show which features it needs.

### It found a bug in my Raft first

The first long sweep crashed: a leader's `nextIndex` had become `NaN`. A follower had refused an AppendEntries because the request's term was out of date, and a refusal like that carries no hint about the log. While it was in flight, the leader stepped down and was elected again, in exactly the follower's term. So the old refusal arrived looking like an answer to the new term's request. The fix: every reply names the term of the request it answers (`reqTerm`), and a leader ignores replies to earlier terms. A random search found a message ordering I would not have thought to write a test for. It has a unit test now.

### The nightly fuzz found another

The first nightly run on fresh seeds failed. Seed 2,079,302,579 was still going after 300,000 events, where healthy runs need under 50,000. Shrunk, it took one partition: two of five servers were cut off for 6.6 seconds and came back 550 entries behind. The leader caught each one up a batch at a time, and every successful reply sent the next batch. But this run's network duplicated 3% of messages, and when a reply arrived twice, both copies sent a batch. Now two streams were catching up the same server, and each further duplicate split one again, so their number grew exponentially. In the 0.87 simulated seconds after the partition healed, the servers exchanged 257,000 messages, against about 1,000 a second before.

The fix: a reply sends more only if it moves the follower's match index forward, and a refusal probes again only if it moves the probe back. A lost batch waits for the next heartbeat. Broadcasts and heartbeats had been starting spare streams the same way, so the fix also cut the messages sent across the 1,000 sweep seeds by 15%, with about the same number of client operations completed. A unit test and the shrunk repro guard it now.

The fix changed the timing of every run, and that moved the rarest bug. About one seed in 1,000 catches the Figure 8 bug, and its catches in the first 2,000 seeds went from 3 to none. Over 8,000 seeds it was caught 12 times before the fix and 7 after, too few to tell apart. So the sweep now runs 5,000 seeds per bug instead of 2,000.

## Running it

Node 20 or later, no install step.

```sh
node --test                                  # 49 tests: Raft rules, checker, simulator, bug seeds
node scripts/sweep.mjs                       # the full sweep (about 10 minutes); writes data/results.json
node scripts/sweep.mjs --fuzz --seeds 3000   # new seeds only; exits 1 with a shrunk repro on a failure
```

Replay any seed, with or without a bug:

```js
import { runCase } from './js/run.js';
import { swarm } from './js/swarm.js';

const cfg = swarm(45);
cfg.raft.bugs = { forgetVote: true };
console.log(runCase(cfg).violations);
// [{ kind: 'election-safety', time: 6996, detail: 'S1 and S3 were both elected leader in term 2' }]
```

The site is static: serve the folder with any web server and open `index.html`. Scenario links work too, such as `#bug-forgetVote/274` or `#chaos/42`.

## Layout

| File | |
|---|---|
| `js/raft.js` | one Raft server: a deterministic state machine |
| `js/sim.js` | the simulator: event queue, network, disks, crashes, clocks |
| `js/rng.js`, `js/queue.js` | seeded random streams (sfc32), the event heap |
| `js/nemesis.js`, `js/swarm.js` | fault schedules, per-seed configurations |
| `js/client.js`, `js/kv.js` | clients with retries and sessions; the key-value state machine |
| `js/observer.js`, `js/linear.js` | the safety checks and the linearizability checker |
| `js/shrink.js`, `js/run.js` | ddmin shrinking; one run plus its checks |
| `js/view.js`, `js/app.js` | the visualiser |
| `scripts/sweep.mjs` | seed sweeps and nightly fuzzing |

## Limits

The cluster has a fixed membership (no joint consensus), and the disk fails only by crashing: no torn writes or corruption. The servers exchange messages inside one process, so this is a model of a deployment rather than one. Checking linearizability is NP-complete in general. Splitting by key and memoising keep these histories to under a thousand search steps per run on average, and the search reports when it runs out of budget rather than guessing.

## References

- Diego Ongaro and John Ousterhout. [In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf). USENIX ATC, 2014.
- Diego Ongaro. [Consensus: Bridging Theory and Practice](https://github.com/ongardie/dissertation). PhD thesis, Stanford, 2014.
- Jingyu Zhou et al. [FoundationDB: A Distributed Unbundled Transactional Key Value Store](https://www.foundationdb.org/files/fdb-paper.pdf). SIGMOD, 2021.
- Jeannette Wing and Chun Gong. Testing and Verifying Concurrent Objects. Journal of Parallel and Distributed Computing, 1993.
- Gavin Lowe. Testing for Linearizability. Concurrency and Computation: Practice and Experience, 2017.
- Alex Horn and Daniel Kroening. Faster Linearizability Checking via P-Compositionality. FORTE, 2015.
- Alex Groce, Chaoqiang Zhang, Eric Eide, Yang Chen and John Regehr. Swarm Testing. ISSTA, 2012.
- Andreas Zeller and Ralf Hildebrandt. Simplifying and Isolating Failure-Inducing Input. IEEE Transactions on Software Engineering, 2002.
- Kyle Kingsbury's [Jepsen](https://jepsen.io/) analyses, and Anish Athalye's [Porcupine](https://github.com/anishathalye/porcupine).
