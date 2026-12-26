/-! The scheduling and worker-lifecycle decisions of the fork-join executor,
translated from
`crates/actor/adaptor-std/specs/impl/std_fork_join_executor_impl.qnt`
(#118, #2399, #2896).

What is translated:

| `std_fork_join_executor_impl.qnt` | here |
|---|---|
| `cap` | `cap` |
| `wakesPeer` | `wakesPeer` |
| `signal` (`Gone` -> `Signalled` lazy startup) | `spawnsWorker` |
| `prefersLocal` | `prefersLocal` |
| `nextStreak` | `nextStreak` |
| `streak`, `bypassed` of a worker, and what `taken` does to them | `Counters`, `Claim`, `claim` |
| `boundedWait` | `BoundedWait` |
| `workVisible`, `noSpareSignal`, lazy start, arrival, idle retirement, for any number of workers | `Pool`, `Step`, `Sound` |

From `crates/actor/adaptor-std/specs/interface/std_fork_join_blocking_contract.qnt` (#2715):

| `std_fork_join_blocking_contract.qnt` | here |
|---|---|
| `atFullThrottle` | `atFullThrottle` |
| `defaultMinimumRunnable` | `defaultMinimumRunnable` |
| `effectiveLimit` | `effectiveLimit` |

From `crates/actor/adaptor-std/specs/impl/std_fork_join_handover_impl.qnt`:

| `std_fork_join_handover_impl.qnt` | here |
|---|---|
| `Gate` | `Gate` |
| `callsForWorker` | `callsForWorker` |
| `nextInTurn` | `slotsBefore` |

The pool shows its `Gate` in one word, which has 15 bits for each count. The
model leaves that out, and `Gate.fitted` says what the word has to show.
-/

namespace ForkJoinDecision.Spec

/-- `cap`: the most local claims in a row while other work waits. -/
def cap : Nat := 3

/-- `wakesPeer`. -/
def wakesPeer (pending asleep signalled : Nat) : Bool :=
  decide (asleep > 0) && decide (signalled < pending)

/-- Whether a submission lazily spawns a thread on an unspawned (`Gone`) slot. -/
def spawnsWorker (pending asleep signalled starting unspawned : Nat) : Bool :=
  decide (asleep = 0) && decide (unspawned > 0) && decide (signalled + starting < pending)

/-- `prefersLocal`. -/
def prefersLocal (own foreign streak : Nat) : Bool :=
  decide (own > 0) && (decide (foreign = 0) || decide (streak < cap))

/-- `nextStreak`. -/
def nextStreak (streak : Nat) (fromLocal : Bool) : Nat :=
  if fromLocal = false then 0 else if streak < cap then streak + 1 else cap

/-- `atFullThrottle`: Pekko v2.0.0 `ForkJoinExecutorConfigurator.scala:72`. -/
def atFullThrottle (active parallelism : Nat) : Bool :=
  decide (active ≥ parallelism)

/-- `defaultMinimumRunnable`: `math.min(8, math.max(1, parallelism / 2))`, Pekko
v2.0.0 `ForkJoinExecutorConfigurator.scala:44`. -/
def defaultMinimumRunnable (parallelism : Nat) : Nat :=
  min 8 (max 1 (parallelism / 2))

/-- `effectiveLimit`: the most workers of a pool while `blocked` of them are
inside `blocking`, by `maximum-pool-size` and `minimum-runnable` of Pekko v2.0.0
`reference.conf:492-514`. The sum has no upper end here. -/
def effectiveLimit (parallelism maxPool minRunnable blocked : Nat) : Nat :=
  if blocked = 0 ∨ min minRunnable parallelism = 0 then parallelism
  else min maxPool (max parallelism (blocked + min minRunnable parallelism))

/-- What a worker carries from one claim to the next. -/
structure Counters where
  streak : Nat
  bypassed : Nat

/-- The queue lengths a worker finds when it claims. -/
structure Claim where
  own : Nat
  foreign : Nat

/-- The counters after one claim, as in `taken`: `bypassed` counts the local
claims in a row that passed over waiting foreign work. -/
def claim (c : Counters) (q : Claim) : Counters :=
  let fromLocal := prefersLocal q.own q.foreign c.streak
  { streak := nextStreak c.streak fromLocal,
    bypassed := if fromLocal && decide (q.foreign > 0) then c.bypassed + 1 else 0 }

/-- `boundedWait` for one worker. -/
def BoundedWait (c : Counters) : Prop := c.bypassed ≤ cap

/-! ### The workers of a pool

The counters of `ForkJoinState`, and what the condition variable holds. A `Step`
is one critical section of the executor's lock, a part of one, or a notification,
which the executor sends after it has let the lock go. Every worker slot is in
one of five disjoint states: `running`, `asleep`, `signalled`, `starting`
(lazily spawned, not yet arrived in `take`), or `gone` (no live thread). A
thread of a worker that sleeps or is signalled is either blocked in the
condition variable, or notified: on its way back to the lock. Which of the two
it is does not tell whether its worker counts as asleep or as signalled. -/

structure Pool where
  pending : Nat
  /-- Workers that run a callback or look for a task. -/
  running : Nat
  asleep : Nat
  signalled : Nat
  /-- Workers lazily spawned that have not yet called `arrive`. -/
  starting : Nat
  /-- Workers with no live thread (`Gone`). -/
  gone : Nat
  blocked : Nat
  notified : Nat
  /-- Notifications a submission has counted as a signal and not sent yet. -/
  unsent : Nat

/-- `notify_one`: moves one blocked thread, if there is one. -/
def notifyOne (p : Pool) : Pool :=
  if p.blocked > 0 then { p with blocked := p.blocked - 1, notified := p.notified + 1 } else p

/-- `enqueue`: counts the signal or lazily spawns an unspawned slot. The
notification follows without the lock. -/
def enqueue (p : Pool) : Pool :=
  if wakesPeer (p.pending + 1) p.asleep p.signalled then
    { p with pending := p.pending + 1, asleep := p.asleep - 1,
             signalled := p.signalled + 1, unsent := p.unsent + 1 }
  else if spawnsWorker (p.pending + 1) p.asleep p.signalled p.starting p.gone then
    { p with pending := p.pending + 1, gone := p.gone - 1,
             starting := p.starting + 1 }
  else { p with pending := p.pending + 1 }

/-- The steps of the executor before its shutdown. A panic is `claims`: the
replacement counts as the worker it replaces. -/
inductive Step : Pool → Pool → Prop
  /-- A callback or an outside thread submits a task. -/
  | submits (p : Pool) : Step p (enqueue p)
  /-- A submission that has let the lock go sends its notification. -/
  | notifies (p : Pool) (u : p.unsent > 0) :
      Step p (notifyOne { p with unsent := p.unsent - 1 })
  /-- A lazily started worker arrives and takes a task. -/
  | arrivesToTask (p : Pool) (st : p.starting > 0) (w : p.pending > 0) :
      Step p { p with starting := p.starting - 1, running := p.running + 1,
                      pending := p.pending - 1 }
  /-- A lazily started worker arrives and finds its task already taken. -/
  | arrivesToNothing (p : Pool) (st : p.starting > 0) (e : p.pending = 0) :
      Step p { p with starting := p.starting - 1, running := p.running + 1 }
  /-- A running worker takes a task. -/
  | claims (p : Pool) (h : p.running > 0) (w : p.pending > 0) :
      Step p { p with pending := p.pending - 1 }
  /-- A running worker finds no task and blocks. -/
  | sleeps (p : Pool) (h : p.running > 0) (e : p.pending = 0) (s : p.signalled = 0) :
      Step p { p with running := p.running - 1, asleep := p.asleep + 1, blocked := p.blocked + 1 }
  /-- A running worker finds no task, but a signal it answers itself. -/
  | answersAtOnce (p : Pool) (h : p.running > 0) (e : p.pending = 0) (s : p.signalled > 0) :
      Step p { p with asleep := p.asleep + 1, signalled := p.signalled - 1 }
  /-- A notified thread answers a signal and takes a task. -/
  | wakesToTask (p : Pool) (n : p.notified > 0) (s : p.signalled > 0) (w : p.pending > 0) :
      Step p { p with notified := p.notified - 1, signalled := p.signalled - 1,
                      running := p.running + 1, pending := p.pending - 1 }
  /-- A notified thread answers a signal and finds its task taken. -/
  | wakesToNothing (p : Pool) (n : p.notified > 0) (s : p.signalled > 0) (e : p.pending = 0) :
      Step p { p with notified := p.notified - 1, signalled := p.signalled - 1,
                      running := p.running + 1 }
  /-- A notified thread finds no signal and blocks again. -/
  | blocksAgain (p : Pool) (n : p.notified > 0) (s : p.signalled = 0) :
      Step p { p with notified := p.notified - 1, blocked := p.blocked + 1 }
  /-- A blocked thread wakes without a notification. -/
  | wakesSpuriously (p : Pool) (b : p.blocked > 0) :
      Step p { p with blocked := p.blocked - 1, notified := p.notified + 1 }
  /-- A notified thread times out with no signal and no work, retiring to `gone`. -/
  | retiresNotified (p : Pool) (n : p.notified > 0) (s : p.signalled = 0) (e : p.pending = 0) :
      Step p { p with notified := p.notified - 1, asleep := p.asleep - 1, gone := p.gone + 1 }
  /-- A notified thread times out after answering a spare signal with no work, retiring to `gone`. -/
  | retiresAfterSignal (p : Pool) (n : p.notified > 0) (s : p.signalled > 0) (e : p.pending = 0) :
      Step p { p with notified := p.notified - 1, signalled := p.signalled - 1, gone := p.gone + 1 }
  /-- A blocked thread times out with no signal and no work, retiring to `gone`. -/
  | retiresBlocked (p : Pool) (b : p.blocked > 0) (s : p.signalled = 0) (e : p.pending = 0) :
      Step p { p with blocked := p.blocked - 1, asleep := p.asleep - 1, gone := p.gone + 1 }

/-- The states a pool of `workers` slots reaches. All workers start `gone`
and are spawned lazily on submission. -/
inductive Reachable (workers : Nat) : Pool → Prop
  | start : Reachable workers ⟨0, 0, 0, 0, 0, workers, 0, 0, 0⟩
  | step {p q : Pool} (h : Reachable workers p) (s : Step p q) : Reachable workers q

/-- What every step keeps. -/
structure Sound (workers : Nat) (p : Pool) : Prop where
  /-- Every worker slot is running, asleep, signalled, starting, or gone. -/
  workers_kept : p.running + p.asleep + p.signalled + p.starting + p.gone = workers
  threads_kept : p.asleep + p.signalled = p.blocked + p.notified
  /-- Each signal has a notified thread, or a notification still to be sent. -/
  signals_reach_threads : p.signalled ≤ p.notified + p.unsent
  /-- While a worker sleeps, each waiting task has a signal. -/
  sleepers_see_work : p.asleep = 0 ∨ p.pending ≤ p.signalled
  /-- `workVisible`: while a worker sleeps or is unspawned, each waiting task has
  a signal or a starting thread. -/
  work_visible : (p.asleep = 0 ∧ p.gone = 0) ∨ p.pending ≤ p.signalled + p.starting

/-! ### What the pool shows to those who do not hold its lock -/

/-- `Gate`. -/
@[ext]
structure Gate where
  asleep : Nat
  signalled : Nat
  starting : Nat
  unspawned : Nat
  looking : Bool
  closed : Bool
  surplus : Bool
  full : Bool

/-- The largest count that 15 bits hold. -/
def countMax : Nat := 32767

/-- `g` with each count cut down to one that fits. -/
def Gate.fitted (g : Gate) : Gate :=
  { g with asleep := min g.asleep countMax, signalled := min g.signalled countMax,
           starting := min g.starting countMax, unspawned := min g.unspawned countMax }

/-- `callsForWorker`: a submission that leaves `waiting` tasks in its queue goes
to the pool's lock. -/
def callsForWorker (g : Gate) (waiting : Nat) : Bool :=
  g.looking || wakesPeer waiting g.asleep g.signalled ||
    spawnsWorker waiting g.asleep g.signalled g.starting g.unspawned

/-- `nextInTurn`: how many slots have their turn before `peer` does, when the
slots `0` to `last` are served round and round and `served` was the latest. -/
def slotsBefore (last served peer : Nat) : Nat :=
  if served < peer then peer - served - 1 else last - served + peer

end ForkJoinDecision.Spec
