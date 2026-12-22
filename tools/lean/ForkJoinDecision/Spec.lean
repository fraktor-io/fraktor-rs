/-! The scheduling decisions of the fork-join executor, translated from
`crates/actor/adaptor-std/specs/std_fork_join_executor.qnt` (#118).

What is translated:

| `std_fork_join_executor.qnt` | here |
|---|---|
| `cap` | `cap` |
| `wakesPeer` | `wakesPeer` |
| `prefersLocal` | `prefersLocal` |
| `nextStreak` | `nextStreak` |
| `streak`, `bypassed` of a worker, and what `taken` does to them | `Counters`, `Claim`, `claim` |
| `boundedWait` | `BoundedWait` |
| `workVisible`, `noSpareSignal`, for any number of workers | `Pool`, `Step`, `Sound` |
-/

namespace ForkJoinDecision.Spec

/-- `cap`: the most local claims in a row while other work waits. -/
def cap : Nat := 3

/-- `wakesPeer`. -/
def wakesPeer (pending asleep signalled : Nat) : Bool :=
  decide (asleep > 0) && decide (signalled < pending)

/-- `prefersLocal`. -/
def prefersLocal (own foreign streak : Nat) : Bool :=
  decide (own > 0) && (decide (foreign = 0) || decide (streak < cap))

/-- `nextStreak`. -/
def nextStreak (streak : Nat) (fromLocal : Bool) : Nat :=
  if fromLocal = false then 0 else if streak < cap then streak + 1 else cap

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
which the executor sends after it has let the lock go. A thread of a worker that
sleeps or is signalled is either blocked in the condition variable, or notified:
on its way back to the lock. Which of the two it is does not tell whether its
worker counts as asleep or as signalled. -/

structure Pool where
  pending : Nat
  /-- Workers that run a callback or look for a task. -/
  running : Nat
  asleep : Nat
  signalled : Nat
  blocked : Nat
  notified : Nat
  /-- Notifications a submission has counted as a signal and not sent yet. -/
  unsent : Nat

/-- `notify_one`: moves one blocked thread, if there is one. -/
def notifyOne (p : Pool) : Pool :=
  if p.blocked > 0 then { p with blocked := p.blocked - 1, notified := p.notified + 1 } else p

/-- `enqueue`: counts the signal. The notification follows without the lock. -/
def enqueue (p : Pool) : Pool :=
  if wakesPeer (p.pending + 1) p.asleep p.signalled then
    { p with pending := p.pending + 1, asleep := p.asleep - 1,
             signalled := p.signalled + 1, unsent := p.unsent + 1 }
  else { p with pending := p.pending + 1 }

/-- The steps of the executor before its shutdown. A panic is `claims`: the
replacement counts as the worker it replaces. -/
inductive Step : Pool → Pool → Prop
  /-- A callback or an outside thread submits a task. -/
  | submits (p : Pool) : Step p (enqueue p)
  /-- A submission that has let the lock go sends its notification. -/
  | notifies (p : Pool) (u : p.unsent > 0) :
      Step p (notifyOne { p with unsent := p.unsent - 1 })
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

/-- The states a pool of `workers` threads reaches. All start by looking for a
task. -/
inductive Reachable (workers : Nat) : Pool → Prop
  | start : Reachable workers ⟨0, workers, 0, 0, 0, 0, 0⟩
  | step {p q : Pool} (h : Reachable workers p) (s : Step p q) : Reachable workers q

/-- What every step keeps. -/
structure Sound (workers : Nat) (p : Pool) : Prop where
  /-- Every worker is running, asleep or signalled. -/
  workers_kept : p.running + p.asleep + p.signalled = workers
  threads_kept : p.asleep + p.signalled = p.blocked + p.notified
  /-- Each signal has a notified thread, or a notification still to be sent. -/
  signals_reach_threads : p.signalled ≤ p.notified + p.unsent
  /-- `workVisible`: while a worker sleeps, each waiting task has a signal. -/
  work_visible : p.asleep = 0 ∨ p.pending ≤ p.signalled

end ForkJoinDecision.Spec
