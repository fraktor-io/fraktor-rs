# How a caller waits for the end of a system

`terminate_and_run` and the drop of an `ActorSystem` end a system and stay until it
has ended. While a thread of a pool still ran an actor, such a caller went round in
a loop and kept a whole processor busy. It sleeps now, and whoever does the last of
the work wakes it. This page describes the protocol
([#2480](https://github.com/fraktor-io/fraktor-rs/issues/2480)), what a user can
notice, and how it is checked.

[#2446](https://github.com/fraktor-io/fraktor-rs/issues/2446) has changed the code
since. The guardians are actors with mailboxes, the end follows from their stops, and
the boundary carries no messages: a message goes to the mailbox of its recipient, or to
the function of a function reference, on the thread of the sender. The section
[Verification](#verification) describes the model, the replay and the tests of the code
as it is now, and so does [Memory order](#memory-order), except for the right to poll.
The other sections describe the code before that change. Of what they say about the end,
only the rules for the caller still hold: it drives, looks, registers its signal, looks
again, and sleeps. The drive of the end from stage to stage, the list of runs that the end
gathers, and the poll of the boundary are gone.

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
outside the system answers a termination hook. The head of the file names the
code of Pekko that it follows and each deliberate change.

### Which code a step stands for

| Step of the replay | Function of the model | Code |
| --- | --- | --- |
| `Asks` | `asks` | `ActorSystem::terminate_and_run`, until the caller leaves or asks for a signal |
| `GoesOn` of the caller | `callerSignalReady` | `EndWait::look`, from the signal that is made to the second look |
| `Wakes` | `callerWakes` | `EndWait::run`, from the sleep to the next look |
| `Takes` | `workerTakes` | a thread of the pool takes the mailbox of the actor, or the task that runs the termination callbacks |
| `GoesOn` of a thread | `workerGoesOn` | `receive` or `post_stop` of the actor returns, or a callback does |
| `Posts` | `hookPosts` | a hook tells `/system` `TerminationHookDone` |
| `Rest` | | nothing moves any more |

The guardians run in the steps of the caller (`driveGuardians`, `EndWait::drive`),
because their dispatcher has no executor in the replay. When `/` has stopped, the
callbacks go to the pool (`Executor::root_guardian_ended`), and the end completes after
them (`Executor::finish_after_termination_callbacks`).

`live` of the model is the count of `ReservationTracker`, `tickets` the queue of the
pool, and `registered` and `raised` are the signal of the caller.

### What the replay sees of each step

The [replay](../../crates/actor/kernel/src/kernel/executor/system_end_waits_mbt_test.rs)
gives every context of the model a thread of its own and a real system. The pool,
the signal, the actor, the hook, and the callback belong to the replay. A thread stops
where the system calls one of them.

After each step it compares the count, the number of runs that wait for the pool,
whether the actor has stopped, whether the end has completed, whether a caller sleeps
and its signal is raised, and where each thread stands. The random walks have to take
every step of the table.

What another thread does inside a step is not reachable without a hook in production
code. loom covers the count and the signal (see [The memory order](#the-memory-order)),
and it runs the real mailbox with the real count
([`unlocked_send_loom.rs`](../../tools/kernel-loom-tests/tests/unlocked_send_loom.rs)).

Two tests run the same wait on the real pools, with threads that nobody stops:
`terminate_and_run_sleeps_until_the_run_on_a_thread_pool_ends` and its counterpart
for the fork-join pool, in
[`system_end_wait_test.rs`](../../crates/actor/bundle/tests/system_end_wait_test.rs).

### Broken versions

Each defect switches one rule off. Its run breaks the contract of the model
(`system_end_waits_rules`), and its replay differs from the real system at the named
step.

| Defect | What it does | Rule of the contract | The replay differs at |
| --- | --- | --- | --- |
| `lastIsSilent` | the last piece of work wakes nobody | a caller that sleeps is woken (`missedWake`) | `GoesOn`: the real signal is raised |
| `looksThenRegisters` | the caller sleeps without the second look | the same | `GoesOn`: the real caller does not sleep |
| `armsAtTheClose` | the end completes before its callbacks have run | the end completes after its callbacks (`completedBeforeCallback`) | `Wakes`: the real end has not completed |

The former model had more defects: of the drive of the end, of the list of runs, and
of the poll of the boundary. They went with the code that they broke, and so did the
unit tests that set them up, such as
`a_waiting_caller_finds_the_end_due_before_the_last_task_has_settled`.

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

- The model has one caller, two threads of the pool, one thread outside, and one actor
  with one message. Its guardians run on the thread of the caller.
- CI proves the invariant by induction with Apalache: it holds at the start, and one step
  from any state that keeps it keeps it (`system_end_waits_induction`).
- The model leaves out timers, for which
  `a_timer_that_becomes_the_first_one_wakes_a_waiting_caller` checks the wake-up on
  the real code, a run whose code unwinds, the mailboxes and their refusals
  ([`dispatcher_direct_run_impl.qnt`](../../crates/actor/kernel/specs/impl/dispatcher_direct_run_impl.qnt)),
  and the internal tasks
  ([`pool_drain_idle_impl.qnt`](../../crates/actor/kernel/specs/impl/pool_drain_idle_impl.qnt)).
- Where the default dispatcher has no executor, only the caller runs the guardians.
  `a_message_for_a_guardian_wakes_a_waiting_caller` checks that it wakes for that, and
  `terminate_and_run_inside_a_delivery_of_a_guardian_leaves_the_next_one` that a caller
  inside such a run does not wait for itself.
- The model treats every access as one step for all threads. loom checks the
  memory order that this needs.
