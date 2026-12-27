/-
When a calling-thread mailbox may forget the queue of a sending context, translated from
`crates/actor/kernel/specs/impl/calling_thread_queue_reclaim_impl.qnt` and
`crates/actor/kernel/specs/boundary/calling_thread_queue_reclaim_boundary.qnt` (#2882).

| `.qnt` | here |
|---|---|
| guard of `startSweep` | `MaySweep` |
| guard of `finish`, `isUnchanged` | `MayForget` |
| `visitors` of an entry, `senderHoldsTheEntry` | `Counts` |
| `enter`, which gives each visit a number of its own | `NumberAfter` |
| `startsSweep` of the sweep model | `StartsSweep` |
| `looks` and `newQueues` against `registrations` in `isConsistent` of the sweep model | `IsPaidFor` |

The sweep model is `crates/actor/kernel/specs/impl/calling_thread_queue_sweep_impl.qnt`, with
`crates/actor/kernel/specs/boundary/calling_thread_queue_sweep_boundary.qnt`.

Pekko forgets a queue only when the weak reference to it is cleared, so never that of a live thread
(`testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:80-92`). The model
bounds its visits and leaves the largest values of the counters out; the statements here cover them.
-/

namespace CallingThreadQueueVisits.Spec

/-- `startSweep`: the context has departed for certain, and nobody visits its queue. -/
def MaySweep (isLive : Option Bool) (visitors : Nat) : Prop :=
  isLive = some false ∧ visitors = 0

/-- `finish`: the sweep still may take the queue up, found it drained, and its latest visit is the
one that the sweep noted. Visits may share the number `last`, so it proves nothing. -/
def MayForget (isLive : Option Bool) (visitors lastVisit noted last : Nat) (isDrained : Bool) : Prop :=
  MaySweep isLive visitors ∧ isDrained = true ∧ lastVisit = noted ∧ noted < last

/-- `visitors` tells how many visits are `unended`. A count that has reached `most` does not know it
any more, and stays there. -/
def Counts (visitors most unended : Nat) : Prop :=
  visitors = unended ∨ visitors = most

/-- The number of the visit after `latest`: a new one, up to the largest number `last`. -/
def NumberAfter (latest last number : Nat) : Prop :=
  (latest < last → number = latest + 1) ∧ (latest = last → number = last)

/-- `startsSweep`: a registration starts a sweep when it makes at least 16 queues, and at least half
of all came after the sweep before. -/
def StartsSweep (registered newQueues : Nat) : Prop :=
  16 ≤ registered ∧ registered ≤ 2 * newQueues

/-- The looks so far, and two for each queue that came after the latest sweep, are at most two for
each registration. -/
def IsPaidFor (looks newQueues registrations : Nat) : Prop :=
  looks + 2 * newQueues ≤ 2 * registrations

end CallingThreadQueueVisits.Spec
