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

With the default settings no difference that a user of Pekko can observe was
found. Two parts of Pekko's executor are not available:

- `task-peeking-mode = "LIFO"` cannot be chosen.
- No thread is added for a callback that blocks. The ledger excludes the
  upstream cases about that.

Upstream leaves the starvation case pending on Java 17 and later because of the
pool of that runtime (issue 31117). It runs here.

## What runs on it

The boundary offers the executor, and the setup of the system decides what uses
it:

| Setup of the system | Mailboxes of the default dispatcher | Mailboxes of the internal dispatcher | Tasks given to `ActorSystem::execution_context` |
| --- | --- | --- | --- |
| Neither prerequisites nor executors | The thread that drives the system | The thread that drives the system | `ForkJoinExecutor` |
| `std_dispatcher_prerequisites()` | The thread that drives the system | `ForkJoinExecutor` | `ForkJoinExecutor` |
| The same, and `Dispatchers::with_executor` for the default dispatcher | The registered executor | `ForkJoinExecutor` | The registered executor |

So the change of the default does not move the mailboxes of the default
dispatcher in a system that registers no executor. Such a system gets the new
executor for the tasks of its execution context, and for its internal
dispatcher once it has the prerequisites.

The kernel gives the executor a ticket for each run of a mailbox, and the ticket
names that mailbox ([#105](issue-105-direct-hand-over.md)). The queues and the
cap of this page therefore order mailboxes as they order tasks. A worker prefers
the mailboxes that its own runs woke, and the cap keeps every other mailbox from
starving behind them. A task given to the dispatcher itself, as a future's
callback is, waits in the same queues under the same cap.

## Moving to it

### What changes without a change to your code

`ChannelBoundary` and `TokioBoundary` offer the new executor by default, so a
system that never names a factory is affected too, as the table above shows.
Nothing changes for the mailboxes of its default dispatcher.

Tasks no longer run in the order of all submissions. `ThreadPoolExecutor` has
one queue and starts its tasks first in, first out. On `ForkJoinExecutor` a task
that a running task submitted can start before an older task from outside, up to
three times in a row on each worker. Each queue is still first in, first out.

### Going back to the former pool

`default_dispatcher` and `internal_dispatcher` moved from
`ThreadPoolExecutorFactory` to `ForkJoinExecutorFactory`. The former sizes are:

| Dispatcher | Threads |
| --- | --- |
| Default | `scaled_pool_size(8, 1.0, 64)` |
| Internal | `scaled_pool_size(4, 1.0, 64)` |

A system that relied on the boundary's default registers the pool in its setup:

```rust
let threads = NonZeroUsize::new(scaled_pool_size(4, 1.0, 64)).expect("at least four threads");
let pool = Arc::new(ThreadPoolExecutorFactory::new(threads));
let dispatchers = Dispatchers::with_defaults().with_executor(INTERNAL_DISPATCHER_ID, pool, Throughput::new(5));
let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
```

- **Internal dispatcher:** only its mailboxes and tasks move. The settings are
  enough as well: `ExecutorKind::ThreadPool` for `INTERNAL_DISPATCHER_ID` makes a
  `ThreadPoolExecutor`. Its size then comes from the settings of the thread pool,
  which by default is three threads for each core, at least 8 and at most 64.
- **Default dispatcher:** registering an executor for `DEFAULT_DISPATCHER_ID`
  also moves its mailboxes from the driving thread to that executor. So does
  `BootstrapSetup::with_default_execution_context`. No setup moves only the tasks
  of `ActorSystem::execution_context`. For those, register a dispatcher under a
  name of your own and give the tasks to
  `ActorSystem::dispatcher_execution_context`. The executor settings of the
  default dispatcher do not reach the factory of the boundary, so
  `ExecutorKind::ThreadPool` there changes nothing.

## Scheduling

Each worker has a queue for what its own callback submits. One more queue takes
every other submission. Tasks carry their place in the order of all
submissions. The foreign work of a worker is what waits in the outside queue
and in the queues of the other workers, and the oldest of it comes first.

Each queue has a mutex of its own. One more, the pool's lock, is for the workers
that sleep, start, end, or block. A submission stores its task under the lock of
the queue, and there it also reads the gate. The gate is one atomic word that
shows what the last section under the pool's lock left behind. If no worker is
free, the submission is done. Otherwise it takes the pool's lock and calls one.

A worker that finds no task takes the pool's lock and looks: it notes that at
the gate, and then counts the tasks of every queue under the lock of that queue.
It sleeps only if it has counted none. So it counts a new task, or the
submission of that task finds the note and waits for the pool's lock. No wakeup
falls between the two. The notification itself goes out after the pool's lock is
released.

A worker that looks takes one task and calls another worker if it has counted
more. The one it takes may be a task that it has not counted, when two workers
submit at the same time. It then calls one too few. For that reason a submission
that has found the note counts the tasks of all queues, and not only its own.

Tasks from outside have a place in the order of all submissions. What a callback
submits counts as submitted right after the latest task from outside, so the
tasks of two workers may be equally old. Another worker then serves the two in
turn.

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

A larger cap would have to pay for the longer wait. What it could save is the
look at the other queues, which a worker takes only once its streak is at the
cap. That cost has not been measured, so the cap stays at three.
The cap applies only while foreign work waits. Two actors that talk to each
other on one worker stay there for as long as nothing else does.

The bound counts claims and gives no time. A callback that never returns holds
its worker.

## Verification

| Evidence | What it shows |
| --- | --- |
| [Quint model](../../crates/actor/adaptor-std/specs/impl/std_fork_join_executor_impl.qnt) | Two workers. A step is a submission, a claim with the sleep that follows when no task waits, a panic with the claim of the replacement, a wakeup, or the shutdown. No task is lost, claims take the oldest task, no task waits beside a sleeping worker without a signal, and the cap holds. Ten broken models each violate the invariant that names their fault. |
| Lean proofs in `tools/lean/product/ForkJoinDecision` | The three Rust functions equal the Quint ones for all inputs. `bounded_wait` holds for a Lean model of how one worker counts its claims, not for the queues of the executor. `a_signal_has_a_sleeper_and_a_task`: a submission sends no spare signal. `waiting_work_has_a_worker` and `each_waiting_task_has_a_notification` hold in every state that a Lean model of the counters and the condition variable reaches, for any number of workers. They say that the pool is never all asleep beside work. They do not say that a task runs in the end, because a callback may never return. Both models are written by hand after `fork_join_state.rs` and `fork_join_executor.rs`. |
| [Replay test](../../crates/actor/adaptor-std/tests/std_fork_join_executor_mbt_test.rs) | A real pool of two threads runs the traces of the model and agrees after each input. The traces of nine broken models disagree at the step that carries the fault. |
| [`ForkJoinPoolStarvationSpec`](../../crates/actor/bundle/tests/fork_join_pool_starvation_spec.rs) | Two actors keep sending to themselves on a pool of two threads. The names of the threads show that the first message of each ran on a thread of its own, and that no actor or task of the test ran outside the pool. The ported case sends 1,000 pings to a third actor, and an added case gives the dispatcher 1,000 tasks. Both wait in the executor behind the two busy actors, so both depend on the cap. Without it, the first task of the added case times out. |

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

After a panic the executor checks under the lock whether a worker is still
needed, releases the lock, and starts the replacement, which then claims. The
model has one step for all of this. Other steps can come in between, but they
see the same counts before and after: the worker counts as running until the
replacement claims. A shutdown in between leaves the replacement to run what
waits, and a unit test covers that.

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
same scenarios on the new and the former executor in one process. At most two
actors can run at once in `ping_pong_threads` and `mpsc_contention_threads`. The
`burst` scenarios show how the executor wakes many workers:

```sh
ACTOR_COMPARE_THREADS=1,2,4,8 scripts/bench_actor_compare.sh --locked -- '_threads/fraktor_classic_(std|thread_pool)/'
```
