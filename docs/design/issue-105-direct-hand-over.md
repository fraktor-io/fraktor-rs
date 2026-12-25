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
compare-and-swap owns the run and its reservation. A ticket holds a handle of
the mailbox and the number. It does not own the run.

- **Numbers.** Each mailbox has one sequence. Only the holder of the scheduled
  bit draws from it. A mailbox and a number name one run and never a second one.
- **A sender** that wins the scheduled bit leaves the number in the mailbox. It
  then reads the closed flag and the end flag. If one of them is up, it takes
  its own number back and the run goes to the list, where a closed mailbox is
  refused. Then it hands the executor the ticket, also when somebody else took
  the number, because the run may be in the list and need this ticket.
- **A thread of the executor** enters its run frame first and takes the number
  after that. A ticket whose number is gone runs the first entry of the list
  that belongs to its dispatcher.
- **A ticket refused twice** takes back only its own number and leaves the
  mailbox idle, as in Pekko. The sender keeps a handle of the mailbox for this
  until the executor has answered. A message to an idle actor therefore costs 4
  clones and 5 atomic operations, one more of each than condition 1 of
  [the ownership model](issue-234-multithread-executor.md) allows. The way
  through the list cost the same 4 and 5, but no test counted them. The change
  lowers the locks of such a message from 12 to 10.
  [#2480](https://github.com/fraktor-io/fraktor-rs/issues/2480) removes the
  excess. It hands the mailbox itself to the executor, without a ticket and
  without a number.
- **A close** sets the closed flag, takes the number, and then takes the entries
  of the mailbox out of the list.
- **The end of the system** decides by the count of the live work. A run holds its
  place in the count from just before it is won until it is dropped, and a task for
  a guardian from just before it enters the list until it is done, so no move hides
  one ([#2480](https://github.com/fraktor-io/fraktor-rs/issues/2480)). The first
  decision after the end was asked for moves every waiting run into the list, in
  the same section of the lock, so that a caller that finishes the end finds the
  runs there. From then on runs go through the list as before. Every close of the
  system raises the end flag and moves the runs before it lets nobody in any more.
- **An actor that is not in the table yet** has its runs in the list, because the
  move goes through the table. Coming into the table allows its mailbox to keep a
  run.

The list stays for systems that are driven by hand, for the calling-thread
dispatcher, for work of no mailbox, and for the end.

`WaitingRun` holds the number, whether the run waits, and whether the actor is in
the table in one atomic word. `WaitingRunWord` in the kernel domain crate has the
transitions of that word.

## Memory order

Two threads meet without a common lock. Each writes one word and then reads the
word of the other.

| Side | First | Then |
| --- | --- | --- |
| Sender | leaves its number | reads the closed flag and the end flag |
| Close | sets the closed flag | takes the number |
| End | raises the end flag | takes the number |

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
   stands behind the tickets that the executor already has.
3. The rule that a restarting child of the user guardian runs before other runs
   (`prioritize_run`) holds for systems that are driven by hand and for the end.
4. When the end is asked for, the waiting runs of different actors line up in the
   order of the table and not of their arrival.
5. If an executor drops a ticket without a word and goes on, that actor waits
   until its next stop or the end, as in Pekko. Before, a later ticket would have
   picked the run up.

With more than one worker, none of the orders in points 1 to 4 was fixed before.

`DispatcherExecutor::execute` must not wait for one of the executor's own threads.
The caller may be inside a run, and a fatal end waits for that run.

## Verification

The model is [`dispatcher_direct_run_impl.qnt`](../../crates/actor/kernel/specs/impl/dispatcher_direct_run_impl.qnt).
Three callers send, close mailboxes, and ask for the end, while two workers run
tickets. A step is one access to shared state, or one section of a lock. The head
of the file names the code of Pekko that it follows and each deliberate change.

### Which code a step stands for

| Step of the model | Code |
| --- | --- |
| `send`, `runs` | `Mailbox::try_schedule` by a sender and at the end of a run |
| `kept`, `submits` | `ManualExecutor::keep_in_mailbox`, `look_again` |
| `enlisted` | the section of the list in `ManualExecutor::enqueue` |
| `accept`, `unpark` | `ManualExecutor::dispatch` and the parked tickets |
| `refuse`, `takesBack` | `RecoverHandOver`, `ManualExecutor::take_back` |
| `enters`, `claims`, `pops` | `Executor::run_ticket`, `run_end_until_idle` |
| `leavesG`, `frees` | `Executor::run_ticket_task`: a task for a guardian leaves the run frame, then gives its place in the count back |
| `closing`, `stopInRun` | `Mailbox::close`, `ManualExecutor::take_runs_of` |
| `decide` | `Executor::advance_end_once`, `gather_runs` |
| `shut`, `stops`, `unwinds` | `close_routes`, `Executor::stop_all` |
| `commit` | `commit_actor_entry` |

`last`, `waiting`, and `table` of the model are the three parts of
`WaitingRunWord`. `list` is the queue of `ManualExecutor`, `shares` the count of
`ReservationTracker`, `frame` the `active_runs`, and `parked` the tickets a slot
of `DispatcherPool` keeps.

### What the replay sees of each step

The [replay](../../crates/actor/kernel/src/kernel/executor/direct_run_mbt_test.rs)
runs every context of the model on a thread of its own, against a real system.
Real code stops at two places, in `execute` of the executor and in `receive` of
an actor.

| Steps | How they are checked |
| --- | --- |
| the message and the won bit, the hand-over up to `execute`, an accepted or refused ticket, the start of a run, its end, a close, the request of the end, a dead executor | compared right after the step |
| the draw of a number, leaving it, the two looks, taking it back, the section of the list, entering and leaving the run frame, the claim | together, when the call reaches its next stop |
| what another thread does between two of those steps | not reachable without a hook in production code, so the model alone covers it, together with the race tests in [`waiting_run_test.rs`](../../crates/actor/kernel/src/kernel/executor/waiting_run_test.rs) |
| the stops of the actors once the end has begun | not compared, because the model leaves out the order in which a real system stops its actors |

The replay also leaves out a close from outside while the actor is in `receive`.
There the message of the run counts as received, and the model has this case only
as a stop of the actor in its own run.

### Broken versions

Each fault switches one rule of the protocol off. The number is the length of the
shortest schedule that breaks the invariant, from a complete breadth-first
search. A star marks a fault that a replayed schedule shows on the real code. The
others need a race and run on the model alone.

| Invariant | Says | Broken by |
| --- | --- | --- |
| `oneRunPerMailbox` | a scheduled mailbox has its run in one place, an idle one has none | `boxOwnsRun`\* 5, `refusedStaysScheduled`\* 6 |
| `oneRunner` | one worker at a time runs a mailbox | `loserRuns`\* 15 |
| `sharesBalanced` | there are as many reservations as pieces of live work | `guardianUncounted`\* 1, `closeKeepsShare`\* 4, `refusedKeepsNumber`\* 6 |
| `numberHasABox` | somebody still knows every waiting number | `refusedLeaves`\* 6 |
| `entryHasATicket` | every entry of the list has a ticket | `loserLeaves`\* 10, `closedLeavesNoBox` 15 |
| `endFindsEveryRun` | after the move no mailbox keeps a number | `closeSkipsMove`\* 5, `storesOutsideTable` 7 |
| `decisionSeesEveryRun` | no decision takes the system for idle while a piece of work is left | `decidesByList`\* 5 |
| `refusalTakesItsOwn` | a refused sender takes back only its own run | `refusalByMailbox` 17, `mixedNumbers`\* |
| `noStrandedMessage` | a message in an open mailbox has a run coming | `noLookAgain`\* 11 |
| `closedKeepsNothing` | a closed mailbox keeps neither number nor entry | `noRecheck`\* 4, `closeKeepsNumber`\* 5, `gatherSplit` 7, `gatherIgnoresClose` 7 |
| `parkedIsHandedOver` | an accepted ticket hands the parked ones over too | `directSkipsParked`\* 8 |
| `closeIsAnnounced` | whoever finds the system closed finds the end flag up | `silentClose`\* 2 |
| `quietMeansNothingLeft` | when nothing moves any more, nothing waits | `refusedLeaves`\* 6 |
| `endReleasesEverything` | after the end no reservation is left, also after a stop that unwound | `boxOwnsRun`\* 10, `closeSkipsMove`\* 13 |

The schedule for `mixedNumbers` is a directed run of the model.

### Bounds

- The complete searches have three callers, two workers, two mailboxes, and two
  messages. Two more searches have three messages. They ran outside CI.
- CI checks two steps from every start with Apalache and simulates longer random
  runs.
- The model has one dispatcher. Several dispatchers share the list, its lock, and
  the end, and a ticket serves only its own dispatcher.
- The model treats every access as one step for all threads. The syn-check rule
  keeps the memory order that this needs.
- `run_until_idle` takes a task out of the list before it enters its run frame. A
  decision in between sees neither, but it reads the count, which still holds the
  task ([#2322](https://github.com/fraktor-io/fraktor-rs/issues/2322)).
  `crates/actor/kernel/specs/impl/reserved_end_waits_impl.qnt` covers this.
- Who waits for the end, and how the last work wakes that caller, is in a model of
  its own, [`system_end_waits_impl.qnt`](../../crates/actor/kernel/specs/impl/system_end_waits_impl.qnt).
