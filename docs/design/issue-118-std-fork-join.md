# The fork-join executor of the standard adaptor

[#118](https://github.com/fraktor-io/fraktor-rs/issues/118) plans to
replace the single-queue pool under the default and internal dispatchers of the
`std` adaptor. This page covers the executor. The dispatchers do not use it yet. A worker that goes on with the work it submitted itself does not have to
wait for another thread. The new [`ForkJoinExecutor`](../../crates/actor/adaptor-std/src/thread_pool/fork_join_executor.rs)
does that and still serves work that arrives from elsewhere.

`ThreadPoolExecutor` stays as it was, first in first out. The blocking I/O
dispatcher, pinned dispatchers, and a dispatcher that names the
`thread-pool-executor` use it.

## What Pekko promises

The references are to Apache Pekko v2.0.0 at
`9fbd2283b1cf701c90a1223bf621942c191db61f`. Where Pekko hands a question to the
pool of the Java runtime, its sources and documents do not answer it. Those
rows are Rust design decisions.

| Behavior | Pekko v2.0.0 | `ForkJoinExecutor` |
| --- | --- | --- |
| Which dispatcher uses it | The default dispatcher falls back to fork-join and the internal one names it (`reference.conf:388-400,641-662`). Pinned dispatchers use a thread pool (`Dispatchers.scala:380-393`). | Same. |
| Order of a queue | `task-peeking-mode` is `FIFO` by default (`reference.conf:487-490`). | First in first out for each queue. There is no last in first out slot. |
| Work from outside under internal traffic | It must not starve (`ForkJoinPoolStarvationSpec.scala:60-80`). | A worker makes at most three local claims in a row while other work waits. |
| Wakeups | Not specified. | One signal is under way at a time. The worker that answers it passes it on while tasks remain. |
| A callback that blocks | Starvation is described only for the case where all threads block (`docs/src/main/paradox/typed/dispatchers.md:205`). | A sleeping worker wakes for a task that a running callback submits, and may take it. |
| Shutdown | Not specified for tasks already accepted. | Later submissions are refused and handed back. Accepted tasks run. |
| A callback that panics | Not specified. | A thread with the next number takes the place and the queue of the old one, as in `ThreadPoolExecutor`. |

No difference that a user of Pekko can observe was found. Upstream leaves the
starvation case pending on Java 17 and later because of the pool of that
runtime (issue 31117). It is a full target here.

## Scheduling

Each worker has a queue for what its own callback submits. One more queue takes
every other submission. Tasks carry their place in the order of all
submissions. The foreign work of a worker is what waits in the outside queue
and in the queues of the other workers, and the oldest of it comes first.

All queues and the count of sleeping workers are behind one mutex. Storing a
task and choosing whom to wake is one critical section, and so is finding no
task and going to sleep. A wakeup cannot fall between the two. The model has
the same critical sections, so it needs no weaker assumptions than the code.
A lock per queue can follow if a measurement shows that the mutex is the limit.

Three pure functions in
[`fork_join_decision.rs`](../../crates/actor/adaptor-std/src/thread_pool/fork_join_decision.rs)
decide whether to wake a worker, whether to stay local, and how the streak of
local claims grows.

### Why the cap is three

Foreign work that waits when a streak starts is claimed by that worker at the
latest with the claim after the streak. One claim runs one mailbox, for at most
`throughput` messages.

| Cap | Latest foreign claim | Local messages before it at throughput 5 |
| ---: | ---: | ---: |
| 3 | 4th | 15 |
| 8 | 9th | 40 |
| 16 | 17th | 80 |

A larger cap would have to pay for the longer wait. It has nothing to pay with
here: the worker already holds the mutex when it looks at the foreign queues.
The cap applies only while foreign work waits. Two actors that talk to each
other on one worker stay there for as long as nothing else does.

The bound counts claims and gives no time. A callback that never returns holds
its worker.

## Verification

| Evidence | What it shows |
| --- | --- |
| [Quint model](../../crates/actor/adaptor-std/specs/std_fork_join_executor.qnt) | Two workers with every critical section as a step. No task is lost, claims take the oldest task, no task waits beside a sleeping worker without a signal, and the cap holds. Ten broken models each violate the invariant that names their fault. |
| Lean proofs in `tools/lean/ForkJoinDecision` | The Rust functions equal the Quint ones for all inputs. The cap holds after any number of claims. |
| [Replay test](../../crates/actor/adaptor-std/tests/std_fork_join_executor_mbt_test.rs) | A real pool of two threads runs the traces of the model and agrees after each input. The traces of nine broken models disagree at the step that carries the fault. |

The replay leaves out the model that sends a second signal. A spare wakeup
finds nothing to do, and the executor does not report it.

Some initial states of the model have a worker in the middle of a streak. A
short check then covers the claims around the cap. The runs
`busyWorkersYieldToExternalTest` and `busyWorkerServesBlockedPeerQueueTest`
reach such states from the start.

The model leaves out a failure to start a replacement thread, more than two
workers, and the time an operating system takes to wake a thread.
