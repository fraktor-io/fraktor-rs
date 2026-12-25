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

A waiting run is a number in its mailbox. Whoever takes the number with one
compare-and-swap owns the run and its reservation. The executor gets the mailbox
itself, as in Pekko, and no number
([#2480](https://github.com/fraktor-io/fraktor-rs/issues/2480)). Holding the
mailbox does not mean owning the run.

- **Numbers.** Each mailbox has one sequence. Only the holder of the scheduled
  bit draws from it. A mailbox and a number name one run and never a second one.
- **A sender** that wins the scheduled bit leaves the number in the mailbox. It
  then reads the closed flag. If the mailbox has closed, it takes its own number
  back and gives the run up. Otherwise it hands the executor the mailbox.
- **A thread of the executor** takes the run that waits in its mailbox, whichever
  it is. A mailbox has one waiting run at most. When none waits there, the thread
  runs the first entry of the list that belongs to its dispatcher.
- **A mailbox refused twice** becomes idle, as in Pekko. The sender takes back
  only the run it left, which it knows by the number, because a newer run may
  wait by then. It does this through the reference that it sends to, as Pekko
  calls `mbox.setAsIdle()`. The run gives its own handle to the executor. A
  message to an idle actor therefore costs 3 clones and 4 atomic operations, as
  condition 1 of [the ownership model](issue-234-multithread-executor.md)
  demands. A run that leaves messages has no other reference, so it clones one
  before the hand-over, once for each run.
- **A close** sets the closed flag, takes the number, and then takes the entries
  of the mailbox out of the list.
- **The end of the system** moves no runs
  ([#2446](https://github.com/fraktor-io/fraktor-rs/issues/2446)). The guardians
  have mailboxes of their own, and their runs reach the executor as every other
  run does. A system that is released by force closes every mailbox, and each
  close takes the run that waits there.
- **An actor that is not in the table yet** has its runs in the list. Coming into
  the table allows its mailbox to keep a run.

The list stays for systems that are driven by hand, for the calling-thread
dispatcher, and for work of no mailbox.

`WaitingRun` holds the number, whether the run waits, and whether the actor is in
the table in one atomic word. `WaitingRunWord` in the kernel domain crate has the
transitions of that word.

## Memory order

Two threads meet without a common lock. Each writes one word and then reads the
word of the other.

| Side | First | Then |
| --- | --- | --- |
| Sender | leaves its number | reads the closed flag |
| Close | sets the closed flag | takes the number |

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
   until its next stop or the end, as in Pekko. Before, a later ticket would have
   picked the run up.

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
| `submitted` | `ManualExecutor::keep_in_mailbox`, `look_again`, and `Mailbox::into_task` |
| `accepted` | `ManualExecutor::dispatch` |
| `refusedOnce`, `refusedTwice` | `DispatcherPool::dispatch`, `RecoverHandOver` |
| `ranBox` | `Mailbox::claim_waiting` in `SharedTables::run_ticket` |
| `finished` | the end of a run, and `ManualExecutor::submit_queued` |
| `closedMailbox`, `stoppedInRun` | `Mailbox::close` |
| `shutSystem` | `Executor::force_release` |

`last` and `waiting` of the model are two parts of `WaitingRunWord`. The third
part, whether the actor is in the table, is not in the model. All its actors are.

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
| `noRecheck`, `closeKeepsNumber` | `closedKeepsNothing` |
| `closeKeepsShare` | `sharesBalanced` |
| `boxRunsNothing` | `numberHasABox`, `quietMeansNothingLeft` |
| `boxOwnsRun` | `oneRunPerMailbox` |
| `noLookAgain` | `noStrandedMessage` |
| `silentClose` | `closeIsAnnounced` |

`refusalByMailbox` breaks `refusalTakesItsOwn`. It needs a newer run in the
mailbox of a refused sender, so it runs on the model alone.

### Bounds

- The model has one dispatcher. A thread of an executor serves only its own
  dispatcher.
- The model treats every access as one step for all threads. The syn-check rule
  keeps the memory order that this needs.
- Who waits for the end, and how the last work wakes that caller, is in a model of
  its own, [`system_end_waits_impl.qnt`](../../crates/actor/kernel/specs/impl/system_end_waits_impl.qnt).
