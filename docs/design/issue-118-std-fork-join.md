# The fork-join executor of the standard adaptor

[#118](https://github.com/fraktor-io/fraktor-rs/issues/118) replaces the
single-queue pool under the default and internal dispatchers of the `std`
adaptor. A worker that goes on with the work it submitted itself does not have to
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
| Wakeups | Not specified. | A submission wakes a sleeping worker unless as many woken workers are on their way as tasks wait. |
| A callback that blocks | Starvation is described only for the case where all threads block (`docs/src/main/paradox/typed/dispatchers.md:205`). | A sleeping worker wakes for a task that a running callback submits, and may take it. |
| Shutdown | Not specified for tasks already accepted. | Later submissions are refused and handed back. Accepted tasks run. |
| A callback that panics | Not specified. | A thread with the next number takes the place and the queue of the old one, as in `ThreadPoolExecutor`. |

No difference that a user of Pekko can observe was found. Upstream leaves the
starvation case pending on Java 17 and later because of the pool of that
runtime (issue 31117). Here the case runs in full.

## Scheduling

Each worker has a queue for what its own callback submits. One more queue takes
every other submission. Tasks carry their place in the order of all
submissions. The foreign work of a worker is what waits in the outside queue
and in the queues of the other workers, and the oldest of it comes first.

All queues and the count of sleeping workers are behind one mutex. Storing a
task and choosing whom to wake is one critical section, and so is finding no
task and going to sleep. A wakeup cannot fall between the two. The notification
itself goes out after the lock is released.
A lock per queue can follow if a measurement shows that the mutex is the limit.

Three pure functions in
[`fork_join_decision.rs`](../../crates/actor/adaptor-std/src/thread_pool/fork_join_decision.rs)
decide whether to wake a worker, whether to stay local, and how the streak of
local claims grows.

### Whom a submission wakes

While a worker sleeps, every task that waits has a signal of its own under way.
A burst therefore wakes as many workers as it can use, each from the submission
that needs it. A worker that claims a task has nobody to wake: `no_signal_is_owed`
in the Lean proofs says that the decision would always answer no.

A signal can be left over, when a running worker takes the task before the woken
one arrives. While it is under way, the next submission counts it and sends
none. If the worker that took the task finds no other and would sleep first, it
answers the left-over signal itself. The signal is then gone, and the next
submission sends one again.

The executor first kept one signal under way at a time, and each woken worker
passed it on. That woke the workers of a burst one after the other. With as many
short tasks as threads, it was slower than `ThreadPoolExecutor`.

A notified thread is not tied to a signal. Another worker that finds no task may
answer the signal first, and the notified thread then blocks again. The Lean
model has these steps, spurious wakeups, and the time between the release of the
lock and the notification. It shows that each signal always has a notified
thread, or a notification that is still to be sent.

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
| [Quint model](../../crates/actor/adaptor-std/specs/std_fork_join_executor.qnt) | Two workers. A step is a submission, a claim with the sleep that follows when no task waits, a wakeup, or the shutdown. No task is lost, claims take the oldest task, no task waits beside a sleeping worker without a signal, and the cap holds. Ten broken models each violate the invariant that names their fault. |
| Lean proofs in `tools/lean/ForkJoinDecision` | The three Rust functions equal the Quint ones for all inputs. `bounded_wait` holds for a Lean model of how one worker counts its claims, not for the queues of the executor. `a_signal_has_a_sleeper_and_a_task`: a submission sends no spare signal. `waiting_work_has_a_worker` and `each_waiting_task_has_a_notification` hold in every state that a Lean model of the counters and the condition variable reaches, for any number of workers. They say that the pool is never all asleep beside work. They do not say that a task runs in the end, because a callback may never return. Both models are written by hand after `fork_join_state.rs` and `fork_join_executor.rs`. |
| [Replay test](../../crates/actor/adaptor-std/tests/std_fork_join_executor_mbt_test.rs) | A real pool of two threads runs the traces of the model and agrees after each input. The traces of nine broken models disagree at the step that carries the fault. |
| [`ForkJoinPoolStarvationSpec`](../../crates/actor/bundle/tests/fork_join_pool_starvation_spec.rs) | Two actors that keep sending to themselves on two threads do not hold up 1,000 pings from outside. |

The replay leaves out the model that sends a spare signal. A spare wakeup finds
nothing to do, and the executor does not report it.

With the correct decision, `noSpareSignal` is true by construction: the decision
asks for the very condition the invariant checks. The invariant only tells the
broken model `DuplicateWake` apart. For the code, the evidence is the Lean proof
that `wakes_peer` equals `wakesPeer`, and the replay, which checks what the
executor passes to it.

Some initial states of the model have a worker in the middle of a streak. A
short check then covers the claims around the cap. The runs
`busyWorkersYieldToExternalTest` and `busyWorkerServesBlockedPeerQueueTest`
reach such states from the start.

The Quint model leaves out a failure to start a replacement thread, more than
two workers, the condition variable, and the time an operating system takes to
wake a thread. It also has no step for a worker that answers a left-over signal
itself instead of sleeping. In the model that worker sleeps, and the signalled
one wakes and sleeps again, which ends in the same counts. The Lean model of the
counters has that step, the condition variable, and any number of workers. It
leaves out the contents of the queues, and the shutdown, which wakes every
thread.

## Measurement

`fraktor_classic_std` and `fraktor_classic_thread_pool` in
[`benchmarks/actor-compare`](../../benchmarks/actor-compare/README.md) run the
same scenarios on the new and the former executor in one process:

```sh
ACTOR_COMPARE_THREADS=1,2,4,8 scripts/bench_actor_compare.sh --locked -- '_threads/fraktor_classic_(std|thread_pool)/'
```
