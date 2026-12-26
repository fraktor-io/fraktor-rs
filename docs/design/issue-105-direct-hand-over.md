# Handing a mailbox to its executor without the shared list

A message to an actor on a pool went through two queues. The run of its mailbox
first entered a list that all actors of the system share, and a ticket for that
list then went through the queue of the executor. Each message took the lock of
the shared list twice. This page describes how a run now reaches the executor
without that list
([#105](https://github.com/fraktor-io/fraktor-rs/issues/105)), what a user can
notice, and how the change is checked.

It changes the "Driving with tickets" part of
[the executor design](issue-234-multithread-executor.md).

## What Pekko does

The references are to Apache Pekko v2.0.0 at
`9fbd2283b1cf701c90a1223bf621942c191db61f`.

`Dispatcher.registerForExecution` wins the scheduled bit of a mailbox and hands
the mailbox itself to the executor (`Dispatcher.scala:146-171`). If the executor
refuses twice, the mailbox becomes idle and the error is published. When a run
ends, the mailbox becomes idle and registers itself again if it has work
(`Mailbox.scala:262-272`). There is no other list. The order in which mailboxes
run is the executor's own.

## The protocol

The run of a mailbox waits in the mailbox itself, and the executor gets that
mailbox, as in Pekko
([#2480](https://github.com/fraktor-io/fraktor-rs/issues/2480)). The task that
the executor has owns the run. Whoever has the task runs it, or gives the run up
together with its share of the live work when the task is dropped. Only a close
takes the run earlier. Each of them takes it with one atomic step, so one of them
gets it.

- **No numbers.** A mailbox stays scheduled from the hand-over of a run until the
  run is over, so no second run can wait there to be told apart from the first.
- **A sender** that wins the scheduled bit leaves the run in the mailbox. It then
  reads the closed flag. If the mailbox has closed, it takes the run back and
  gives it up. Otherwise it hands the executor the mailbox.
- **A mailbox knows its executor.** The first hand-over asks the pool for the
  executor and keeps the answer in the mailbox (`ExecutorLink`,
  [#101](https://github.com/fraktor-io/fraktor-rs/issues/101)). Later ones take no
  lock of the pool, as `registerForExecution` only reads the field
  `executorService` (`Dispatcher.scala:62-65`, `:146-154`).
- **A refused mailbox** asks the pool once more, as Pekko reads `executorService`
  again (`Dispatcher.scala:153-158`). It gets another executor when the dispatcher
  has replaced the one that the mailbox knew, and keeps the new one.
- **A mailbox refused twice** becomes idle, as in Pekko. The refused task gives
  its run up first. If the mailbox became idle first, a sender could leave a newer
  run there, and the task would take that one. A message to an idle actor costs
  no clone of the mailbox beside the one for the run, and neither does a run that
  leaves messages: its handle goes to the executor again.
- **A thread of the executor** takes the run that waits in its mailbox. When a
  close has taken it, the thread does nothing.
- **A close** sets the closed flag, takes the waiting run, takes the entries of the
  mailbox out of the list, and gives up the link to the executor for good. A
  hand-over that comes later cannot put the link back.
- **The end of the system** moves no runs
  ([#2446](https://github.com/fraktor-io/fraktor-rs/issues/2446)). The guardians
  have mailboxes of their own, and their runs reach the executor as every other
  run does. A system that is released by force closes every mailbox, and each
  close takes the run that waits there.
- **An actor that is not in the table yet** has its runs in the list. Coming into
  the table allows its mailbox to keep a run.

The list stays for systems that are driven by hand, for the calling-thread
dispatcher, and for work of no mailbox.

### Who holds whom

The link holds the executor and the system strongly. So an attached mailbox keeps
its system, and the system keeps the mailbox in its actor table. The owner
approved this cycle on 2026-12-26 (#101), as an exception to condition 2 of
[the ownership model](issue-234-multithread-executor.md). In Pekko a mailbox
refers to its dispatcher in the same way until `detach`
(`AbstractDispatcher.scala:201-206`). The close of the mailbox ends the cycle, and
the end of a system closes all its mailboxes. The mailbox may close while a
thread hands it over or runs it. So a thread that hands it over has a reference
to the link of its own meanwhile. A thread that runs it takes the mailbox's own
link out of its slot, and puts it back before the mailbox becomes idle, which
counts nothing ([#2480](https://github.com/fraktor-io/fraktor-rs/issues/2480)). The
order matters. Whoever wins the scheduled bit next hands the mailbox over, and
has to find the link there.

In three cases the link does not come back, and the thread drops it:

- The mailbox has closed during the run.
- The run has unwound.
- The system has ended, so it refuses the run.

An open mailbox then asks the pool for its executor at the next hand-over, as at
the first one.

A hand-over takes the link out of its slot (`CellSlot`), clones it, and puts it
back. That is one load, two compare-and-swaps, and one count, all on words that
belong to this mailbox. A load alone would not do: the close could free the link
between the load and the clone.

`WaitingRun` holds whether the run waits and whether the actor is in the table in
one atomic word. `WaitingRunWord` in the kernel domain crate has the
transitions of that word.

## Memory order

Two threads meet without a common lock. Each writes one word and then reads the
word of the other.

| Side | First | Then |
| --- | --- | --- |
| Sender | leaves its run | reads the closed flag |
| Close | sets the closed flag | takes the run |

All of these accesses are `SeqCst`, so at least one side sees the other. With
`Release` and `Acquire` both could read the old value, and a run would stay
behind. The syn-check rule
[`hand-over-order`](../../tools/syn-check/notes/hand-over-order.md) rejects a
weaker ordering there.

## What a user can notice

The order of the messages of one actor does not change. These orders between
different actors, or between an actor and the system's own work, do:

1. Runs of different actors were first in, first out for each dispatcher. The
   executor now decides, as in Pekko. A thread pool keeps the order. A Tokio
   worker prefers the task it woke last, and a worker of the fork-join executor
   prefers its own queue. Both stop after three such tasks in a row while others
   wait.
2. Work that goes to the front or the middle of the list was ahead of waiting
   runs. This is the notice of a failed child for the user guardian, the release
   of a watcher's notices, and the work of a debug subscriber. Its ticket now
   stands behind the work that the executor already has.
3. The rule that a restarting child of the user guardian runs before other runs
   (`prioritize_run`) holds for systems that are driven by hand.
4. If an executor drops a mailbox without a word and goes on, that actor waits
   until the end, as in Pekko: its mailbox stays scheduled, and only a run clears
   that. The lost run no longer counts as live work, so `terminate_and_run` and
   the drop of the system do not wait for it. The owner approved this on
   2026-12-26 (#101).

With more than one worker, none of the orders in points 1 to 3 was fixed before.

`DispatcherExecutor::execute` must not wait for one of the executor's own threads.
The caller may be inside a run, and a fatal end waits for that run.

## Verification

The model is [`dispatcher_direct_run_impl.qnt`](../../crates/actor/kernel/specs/impl/dispatcher_direct_run_impl.qnt).
Three callers send, close mailboxes, and release the system by force, while two
workers run the mailboxes that the executor has. The head of the file names the
code of Pekko that it follows.

### Which code a step stands for

| Step of the model | Code |
| --- | --- |
| `sent` | `Mailbox::try_schedule` by a sender |
| `submitted` | `MailboxRun::hand_over`, `ManualExecutor::link`, and `MailboxRun::into_task` |
| `accepted` | `ExecutorLink::hand_over` |
| `refusedOnce`, `refusedTwice` | `ExecutorLink::hand_over_again` |
| `replaced` | `LazyDispatcherExecutor`, whose `shutdown-timeout` has passed |
| `died` | the drop of the tasks that an executor holds (`Mailbox::give_run_up`) |
| `ranBox` | `Mailbox::enter_slot`, which takes the link out, and `SharedTables::run_handed_mailbox` |
| `finished` | the return of the link, then `MailboxRun::leave_idle` and `ExecutorLink::hand_over` |
| `closedMailbox`, `stoppedInRun` | `Mailbox::close` |
| `shutSystem` | `Executor::force_release` |

`waiting` of the model is one part of `WaitingRunWord`. The other part, whether the
actor is in the table, is not in the model. All its actors are. The model gives
each hand-over a number, which the kernel does not have, so that it can tell
whether a refused sender takes the run of somebody else. `link` of the model tells
whether the mailbox knows an executor, and whether that one has been replaced.
While a thread runs the mailbox, the link is in `asked` of that thread. The end of
the system may come during a run. The thread then drops the link, as after a close.

### What the replay sees of each step

The [replay](../../crates/actor/kernel/src/kernel/executor/direct_run_mbt_test.rs)
runs every context of the model on a thread of its own, against a real system.
Real code stops at two places, in `execute` of the executor and in `receive` of
an actor. The replay compares the state after each step. It also checks that the
address of the task that the executor gets is the address of the mailbox.

What another thread does between the leave and the second look is not reachable
without a hook in production code. The race tests in
[`waiting_run_test.rs`](../../crates/actor/kernel/src/kernel/executor/waiting_run_test.rs)
cover it.

### Broken versions

Each fault switches one rule of the protocol off. The replay rejects each of them
at the step that breaks.

| Broken rule | Invariant that fails |
| --- | --- |
| `refusedStaysScheduled` | `oneRunPerMailbox` |
| `refusedKeepsNumber` | `numberHasABox`, `sharesBalanced` |
| `refusedLeaves` | `quietMeansNothingLeft` |
| `noRecheck`, `closeKeepsNumber`, `closeKeepsLink` | `closedKeepsNothing` |
| `closeKeepsShare` | `sharesBalanced` |
| `idleBeforeLinkBack` | `idleMailboxHasItsLink` |
| `boxRunsNothing` | `numberHasABox`, `quietMeansNothingLeft` |
| `lostBoxKeepsRun` | `numberHasABox`, `quietMeansNothingLeft` |
| `staleGivesUp` | `noStrandedMessage` |
| `noLookAgain` | `noStrandedMessage` |
| `silentClose` | `closeIsAnnounced` |

`idleBeforeGivingUpViolatesContractTest` breaks `refusalTakesItsOwn`. It needs a
newer run in the mailbox of a refused sender, so it runs on the model alone.

loom tries every order in which a mailbox closes while a sender hands it over
([`close_during_hand_over.rs`](../../tools/kernel-loom-tests/src/close_during_hand_over.rs)).
A closed mailbox keeps neither a run nor its executor in any of them.

### Bounds

- The model has one dispatcher. A thread of an executor serves only its own
  dispatcher.
- The model treats every access as one step for all threads. The syn-check rule
  keeps the memory order that this needs.
- Who waits for the end, and how the last work wakes that caller, is in a model of
  its own, [`system_end_waits_impl.qnt`](../../crates/actor/kernel/specs/impl/system_end_waits_impl.qnt).
