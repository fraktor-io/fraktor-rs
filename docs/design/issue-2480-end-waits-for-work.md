# How a caller waits for the end of a system

`terminate_and_run` and the drop of an `ActorSystem` end a system and stay until it
has ended. While a thread of a pool still ran an actor, such a caller went round in
a loop and kept a whole processor busy. It sleeps now, and whoever does the last of
the work wakes it. This page describes the protocol
([#2480](https://github.com/fraktor-io/fraktor-rs/issues/2480)), what a user can
notice, and how it is checked.

The boundary has carried no messages since
[#2446](https://github.com/fraktor-io/fraktor-rs/issues/2446): a message goes to the
mailbox of its recipient, or to the function of a function reference, on the thread of
the sender. What this page says about envelopes at the boundary and about who polls it
describes the code before that change. The model `system_end_waits_impl.qnt` has no
such steps any more.

These words are used below:

- **Live work** is a run of a mailbox or a task for a guardian, from the moment it
  exists until it is done. `ReservationTracker` counts it, wherever it waits or
  runs.
- **The boundary** is a queue that the platform gives the system. An envelope that a
  transport of the caller posts by itself lies there until a context polls it. One
  context at a time polls. A message for a guardian goes to the list of the pool at
  once, and to the boundary only where the default dispatcher has no executor.
- **A drive of the end** moves the end of the system on from stage to stage. One
  context at a time drives.
- **To settle** is to look, where a call into the system ends, whether the end can
  move on, and to drive it if so.

## What Pekko does

The references are to Apache Pekko v2.0.0 at
`9fbd2283b1cf701c90a1223bf621942c191db61f`, below
`actor/src/main/scala/org/apache/pekko`.

`ActorSystem.terminate` starts the end and returns
(`actor/ActorSystem.scala:1118-1135`). `close` starts it and blocks the caller
until `whenTerminated` completes (`:1137-1141`), which is after the termination
callbacks (`:1335-1364`). The blocked caller does no work. The threads of the
dispatchers run the actors, the guardians among them, and the scheduler has a
thread of its own.

Here a caller may be the only one that runs some of the work: a host without
threads has nobody else, the guardians have no mailbox
([#2446](https://github.com/fraktor-io/fraktor-rs/issues/2446)), and the timers of
the actors fire where the system is driven. So the caller works first, and sleeps
only while nothing but the work of other threads can move the end on.

## The protocol

`EndWait::run` repeats four steps.

1. **Drive.** The caller runs every task it can take, those of the pools
   included. It fires the timers that are due, takes what waits at the boundary,
   and moves the end on.
2. **Look.** It reads what is left, and `PoolDrainDecision::decide` says what
   comes next.

   | What the look finds, first match | Next |
   | --- | --- |
   | a task the caller can take now, or an envelope at the boundary | drive |
   | a part of the end that a call has left behind when it unwound | drive |
   | the caller is inside a run, a drive, or a callback of this system | return |
   | live work, or another context that holds the end | sleep |
   | something has ended since the last drive | drive |
   | nothing of these | return |

3. **Register.** Before it sleeps, the caller registers its signal and looks once
   more. A change that came between the first look and the registration is found
   by the second look. A later change finds the signal.
4. **Sleep** until the signal is raised or the first timer is due, and look again.

In the fourth row the caller does not drive. Another context has the end, so a
drive would find nothing and the caller would go round again.

The first row asks what a drive asks when it takes a task
(`ManualExecutor::has_any_runnable`, `pop_any`). A guardian takes one message at a
time, so while a thread delivers to it, its next message waits in the list and nobody
can take it. A caller that counted that message would drive over and over. Inside the
delivery it would never return.

A caller inside its own work never waits, because it would wait for itself. That
is an actor that ends its own system, or a termination callback that does.

`terminate_and_run` stays until nothing is left. The drop of a system goes, instead
of sleeping, once the end is complete. What may be left then is an internal task on
another thread, such as a task of the coordinated shutdown, and it may need a lock
that the caller of the drop holds.

### The order of a look

A look is not one step. Work moves on while the caller reads, so it reads in the
order in which work moves:

1. the list of tasks and the boundary,
2. who polls the boundary,
3. the count of the live work,
4. whether the end is complete,
5. the tables: the run frames, who drives the end, what is left of it,
6. the internal tasks.

An envelope goes from the boundary through the hands of the context that polls
into the list, where it counts. A read that comes later finds it. A task may also
come and end between the read of the count and the read of the tables. It marks the
end as *due* where it leaves its run frame, so the tables still tell of it. An
internal task moves its epoch, which is read last.

A caller that finds an envelope only sleeps or drives once more. A drive of the end
takes a stage for over when it finds nothing, so it looks more carefully
(`Executor::end_has_no_work`). It reads the count and the run frames. When they show
nothing, it takes the right to poll for itself, reads both again, and reads the
boundary last. A run may leave an envelope there until its frame is gone, and no
other drive takes one away meanwhile. So when all of this shows nothing, nothing was
left when the count was read for the second time.

### A run counts before it has its bit

Whoever sends to an actor tries for the bit of its mailbox, and leaves the message
to the run that has the bit already. The end does the same when it tells an actor to
stop. So the count must hold that run, also while the run is still in the hands of the
sender that won the bit. Otherwise a look finds nothing live, and the caller goes
although the actor has not stopped.

A sender therefore takes its place in the count first and tries for the bit after
that (`Mailbox::try_schedule`). When it loses the bit, it gives the place back.

### Who raises the signal

Each of these changes something the caller may wait for, and raises the signal
after that.

| Change | Code |
| --- | --- |
| the last piece of live work ends | `ReservationTracker::release` |
| the end becomes complete | `ReservationTracker::arm_completion` |
| a call into the system ends, and no work is live | `WakeWaiters` |
| a timer becomes the first one that is due | `WakeWaiters` |
| a task comes that the caller can run | `ManualExecutor::dispatch`, `finish_turn`, `return_run`, `notify` |
| the end takes the runs out of their mailboxes and puts them into the list | `SharedTables::leave_gathered` |
| an internal task comes or ends, or a termination callback ends | `InternalTaskExecutor::execute`, `leave` |

Before the end is asked for, a run waits in its mailbox, and only its ticket finds it.
A caller may already wait then, because the coordinated shutdown runs before the end.
So the first drive of the end wakes it once the runs are in the list.

A signal only says that it is worth to look again. A run that ends while other
work is live raises none, because the caller would go back to sleep. While nobody
sleeps, each of these places reads one flag and no lock. A unit test or the replay
fails when any one of them is silent.

### The end goes on while the caller sleeps

The threads of the pool move the end on where their work ends. A drive gives up
when it meets work of another context: a run, a task, or the place that a sender has
taken in the count. Then nobody would drive the end again, unless the context that
was in the way does. So this holds for all of them: **who makes a drive give up looks
at the end after it has let go.**

- A run and a task settle after they have left their frame.
- A sender that loses the bit gives its place in the count back, and so does one
  whose run no executor takes. If nothing is live after that, it leaves an empty
  internal task (`ManualExecutor::hand_end_on`). The thread of the pool that runs the
  task looks at the end, or the caller that drives the system by hand does.

A drive does not give up for a poll of another context. It waits until that is over.

## Memory order

The caller and the context that makes a change meet without a common lock. Each
writes one word and then reads the word of the other.

| Side | First | Then |
| --- | --- | --- |
| Caller | raises the flag `sleepers`, and puts a `SeqCst` fence behind it | looks |
| Context | makes the change | reads the flag |

One of them has to see the other, or the caller sleeps on a signal that nobody
raises. A change is therefore one of two kinds.

| The change | Why the look finds it |
| --- | --- |
| is made under a lock that the look takes too | the lock orders the two |
| is a `SeqCst` access: the count, and the right to poll | the one order of all `SeqCst` accesses and fences |

A call that finds work live raises no signal, and the last piece of that work does.
The caller which that piece wakes must also see what the call has done. So the read
of the count (`ReservationTracker::live`) is `SeqCst` as well.

Whoever asks for the end meets a context that has work in the same way. The request
raises the flag of the end (`SettleAttention::raise_end`), and then reads the count.
The context gives its place in the count back, and then reads the flag
(`SettleAttention::is_end_raised`). All of these are `SeqCst` accesses. So the request
does not find the context, or the context finds the end. The guardians end the system
since #2446, and the kernel leaves no work of the end to such a context any more. The
four accesses keep this order all the same.

## What a user can notice

1. A caller that waits for the end uses no processor time while it waits.
2. The drop of a system waits until the end is complete, as Pekko's `close` does.
   Before, it waited for the runs of actors, but not for the termination callbacks
   that another thread still ran. Its wait has no limit yet.
3. The signal comes from the setup of the system (`DispatcherPrerequisites`), or
   from the execution host. A host without threads, as in a browser or on a
   microcontroller, has none and needs none. A platform that has threads and names
   no signal still goes round.
4. An envelope that a transport posts to the boundary by itself does not wake the
   caller. The caller finds it at its next look, or wakes when a thread of the pool
   puts it into the list. Before, the caller looked there all the time.

`terminate_and_run` returns when it did before. Both also return when nothing but an
answer from outside can move the end on.

## Verification

The model is
[`system_end_waits_impl.qnt`](../../crates/actor/kernel/specs/impl/system_end_waits_impl.qnt).
One caller ends the system, two threads of a pool do its work, and a thread
outside the system answers a termination hook or sends to an actor. A step is one
access to shared state, or one section of a lock. The head of the file names the
code of Pekko that it follows and each deliberate change.

### Which code a step stands for

| Step of the model | Code |
| --- | --- |
| `asks` | `ActorSystem::terminate_and_run`, the drop of an `ActorSystem` |
| `asksForIt` | `ActorSystem::final_terminate`, which the coordinated shutdown calls in its last phase |
| `sends`, `tries`, `hands` | `Mailbox::try_schedule`, `ManualExecutor::dispatch` |
| `tells` | `ManualExecutor::wake_sleepers`, after a task has come into the list |
| `handsOn` | `ManualExecutor::hand_end_on` |
| `takesTicket`, `takesNudge`, `takes`, `enters` | `Executor::run_ticket`, `run_task` |
| `returns`, `leavesFrame` | `Executor::run_ticket_task`, `RunGuard` |
| `givenBack` | `ReservationTracker::release` |
| `settles`, `moves`, `letsGo` | `Executor::advance_end_once` |
| `gathers` | `SharedTables::gather_runs`, `SharedTables::leave_gathered` |
| `reads1` to `reads3` | `Executor::end_has_no_work` |
| `polls`, `reaches`, `lists`, `findsNothing` | `Executor::hand_boundary_to_pool`, `take_one_from_boundary` |
| `closes`, `ends`, `callbackReturns` | `finish_if_ready`, `take_deferred_end`, `ReservationTracker::arm_completion` |
| `tail` | `WakeWaiters` |
| `look1` to `look4` | `Executor::pool_drain_decision` |
| `registers`, `asleep`, `wakes` | `EndWait::look`, `EndWait::run` |
| `posts` | `ShardBoundary::post` of a transport |
| `keeps`, `handsBack` | a scheduler that keeps a run for a while. No code does that yet. |

`live` of the model is the count of `ReservationTracker`, `list` the queue of
`ManualExecutor`, `boxed` the runs that wait in their mailboxes, `frame` the
`active_runs`, `driver`, `owed`, and `due` the fields of `SystemLifecycle`, and
`registered` the flag of `SettleAttention`.

### What the replay sees of each step

The [replay](../../crates/actor/kernel/src/kernel/executor/system_end_waits_mbt_test.rs)
gives every context of the model a thread of its own and a real system. The pool,
the boundary, the signal, and the actor belong to the replay. A thread stops where
the system calls one of them.

| Steps | How they are checked |
| --- | --- |
| the request, a ticket that is taken, `receive` and `post_stop` of the actor, the callback, the poll of the boundary, the look of a drive at an open hook, the making of the signal, the sleep, the post, the wake | compared right after the step: the count, the waiting work, the run frames, the stage, who drives, who sleeps, whether the signal is raised, the completion, and where each thread stands |
| entering and leaving the run frame, giving a place in the count back, the four parts of a look, the close | together, when the call reaches its next stop |
| what another thread does between two of those steps | not reachable without a hook in production code. The model covers it, and the unit tests (formerly `end_stage_work_test.rs`, superseded by #2446 Stage 2 guardian actors) set up some of these moments on real code |
| the steps of a sender from its place in the count to the hand-over of its run | the same, and loom runs the real mailbox with the real count ([`unlocked_send_loom.rs`](../../tools/kernel-loom-tests/tests/unlocked_send_loom.rs)) |
| a run that a scheduler keeps | not reachable, because no scheduler does it yet |

Two tests run the same wait on the real pools, with threads that nobody stops:
`terminate_and_run_sleeps_until_the_run_on_a_thread_pool_ends` and its counterpart
for the fork-join pool, in
[`system_end_wait_test.rs`](../../crates/actor/bundle/tests/system_end_wait_test.rs).

### Broken versions

Each fault switches one rule of the protocol off. The head of the model says which.
The number is the length of the shortest schedule that breaks the invariant, from a
complete breadth-first search. A star marks a fault that a replayed schedule shows
on the real code.

| Invariant | Says | Broken by |
| --- | --- | --- |
| `countsEveryPiece` | the count is the number of pieces of live work | `keptUncounted` 1, `countsAfterTheBit` 5, `taskUncounted`\* 9 |
| `endWaitsForWork` | the end completes after the last piece of work and after its callbacks | `taskUncounted`\* 25 |
| `stageWaitsForWork` | no stage of the end passes work that was left when the drive looked | `boundaryFirst` 17, `passesAPoll` 21 |
| `endCallsBack` | the end completes only after the termination callbacks | `armsAtTheClose`\* 16 |
| `staysToTheEnd` | the caller returns when the end is complete, or when it waits for an answer from outside | `looksAtTheCount`\* 15, `keptUncounted` 18, `countsAfterTheBit` 24, `leavesNoMark` 32, `tablesFirst` 35, `countFirst` 36 |
| `sleeperIsWoken` | when nothing moves any more, a caller that sleeps has been woken | `looksThenRegisters`\* 38, `lastIsSilent`\* 42, `tailIsSilent`\* 45 |
| `sleeperSeesTheList` | no task waits in the list behind a caller that sleeps on | `listIsSilent`\* 20, `gatherIsSilent` 20 |
| `endGoesOn` | without the caller the pool takes the end as far as it goes | `forgetsTheDebt` 56, `losesInSilence` 74 |

The search for `endGoesOn` starts where a caller of `terminate` does not wait. In
the other scopes the caller itself is there until the end.

The faults without a star need a step between two stops of one call. These check
the real code instead:

| Fault | Check |
| --- | --- |
| `passesAPoll` | `a_message_on_its_way_from_the_boundary_into_the_list_is_work` |
| `boundaryFirst` | `a_message_that_a_run_leaves_at_the_boundary_during_a_look_is_work` |
| `gatherIsSilent` | `a_run_that_the_end_takes_out_of_its_mailbox_wakes_a_waiting_caller` |
| `countFirst` | `a_waiting_caller_finds_the_envelope_that_another_context_polls` |
| `tablesFirst` | the signature of `look_at_end`, which takes the count that was read before |
| `leavesNoMark` | `a_waiting_caller_finds_the_end_due_before_the_last_task_has_settled` |
| `forgetsTheDebt` | `termination_drive_handoff.qnt` (superseded by #2446 Stage 2) and its replay |
| `countsAfterTheBit` | `whoever_loses_the_bit_to_a_run_finds_it_in_the_count`, and `loom_finds_the_run_that_counts_only_after_it_has_the_bit` for the broken order |
| `losesInSilence` | `a_thread_of_the_pool_starts_the_end_that_was_left_to_a_sender`, and `a_sender_whose_executor_unwinds_hands_the_end_on` for a run that no executor took |
| `keptUncounted` | nothing yet, because no scheduler keeps a run |

### The memory order

[`end_waits_loom.rs`](../../tools/kernel-loom-tests/tests/end_waits_loom.rs) runs
the kernel's own count, flags, and list of sleepers under loom, with a caller that
goes to sleep, and with a request to end beside a context that has work.

| Model | Threads | Orders that loom tries |
| --- | --- | --- |
| `the_last_work_ends` | 2 | 96 |
| `a_call_ends_beside_the_last_work` | 3 | 18,448, with at most four switches |
| `the_end_completes_beside_the_last_work` | 3 | 19,996, with at most four switches |
| `the_end_closes_without_a_completion_beside_the_last_work` | 3 | 33,069, with at most four switches |
| `a_run_ends_beside_the_request_to_end` | 2 | 15 |
| `a_sender_gives_its_place_back_beside_the_request_to_end` | 2 | 22 |

loom takes a `SeqCst` access for a weaker one. So the atomics that the crate gives to
the kernel ([`atomics.rs`](../../tools/kernel-loom-tests/src/atomics.rs)) keep the
one order of all `SeqCst` accesses themselves, and a read finds the newest value
where that order asks for it. When a model leaves the order out, loom finds the
caller that nobody wakes, and the context that misses the end that has counted it.
When a model leaves the kernel's fence behind the flag of the sleepers out
(`SettleAttention::set_sleepers`), loom finds that caller as well.

### The decision

Lean proves `PoolDrainDecision::decide`
([`PoolDrain/Proofs.lean`](../../tools/lean/product/PoolDrain/Proofs.lean)): a
caller never sleeps while work waits for it, never sleeps inside its own work, and
returns only when none of the inputs calls for more.

### Bounds

- The complete searches have one caller, two threads of the pool, one thread
  outside, one actor with one message, and at most one envelope. Two scopes have a
  second actor, whose run leaves that envelope at the boundary. In two scopes the
  thread outside sends to the first actor whenever it finds the bit free, and in one a
  scheduler keeps a run for a while. Both do so only as long as no more than one ticket
  lies unused. In one scope the caller waits before the end is asked for, and the run
  waits in its mailbox. The others have the run in the list from the start.
- CI checks three steps with Apalache on every pull request that touches the model,
  and more in the full run.
- In the model every message for a guardian goes to the list of the pool, except
  those of a transport. Where the default dispatcher has no executor, only the caller
  delivers to the guardians, and
  `a_message_for_a_guardian_wakes_a_waiting_caller` checks that it wakes for that.
- The model leaves out timers, for which
  `a_timer_that_becomes_the_first_one_wakes_a_waiting_caller` checks the wake-up on
  the real code, a run whose code unwinds, the tickets and their refusals
  ([`dispatcher_direct_run_impl.qnt`](../../crates/actor/kernel/specs/impl/dispatcher_direct_run_impl.qnt)),
  the turns of the guardians
  (`dispatcher_tickets.qnt`, superseded by #2446 Stage 2 guardian actors),
  for which `the_end_of_a_delivery_to_the_system_guardian_wakes_a_waiting_caller` and
  `terminate_and_run_inside_a_delivery_of_a_guardian_leaves_the_next_one` check the look
  on the real code,
  the debt of a settle beside the termination callbacks
  (`termination_drive_handoff.qnt`), and the internal tasks
  ([`pool_drain_idle.qnt`](../../crates/actor/kernel/specs/impl/pool_drain_idle_impl.qnt)).
- The model treats every access as one step for all threads. loom checks the
  memory order that this needs.
- The complete searches ran with `quint verify --backend tlc` of Quint 0.35.0. Those
  for the numbers of the table had one worker, so the schedules are the shortest.
