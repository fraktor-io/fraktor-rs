/-
Who runs the tasks of a queue once its workers leave it, translated from
`crates/actor/adaptor-tokio/specs/impl/tokio_dispatcher_end_impl.qnt` (#3601):

| `.qnt` | here |
|---|---|
| `type Rescue` | `Stage` |
| `endRuntime`, the branch of `EnteredThreads` | `Retires` |
| `takers`, `retiringKeepsCapacity` | `KeepsCapacity` |
| `lastLeft`, the condition of its first branch without `threads` | `AsksForThread` |

`Stage` has one more value, `never`: a pinned executor has one thread that does not depend on the
runtime, so no rescue takes its place. The model leaves the queue of its `PinnedThread` at `Ready`,
because neither `endRuntime` nor `lastLeft` asks for a thread there.

The model gives up tasks only when the system starts no thread (`droppedOnlyWithoutThreads`). The code
learns that only after it has asked, because the worker of a thread that does not start leaves the
queue as well. That second leave finds the stage `reserved`.

Pekko's executor keeps its threads until it is shut down, and then still runs what it has taken
(`actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:135-171`).
-/

namespace QueueRescue.Spec

/-- `Rescue`: what is known of the thread that can take a queue over. -/
inductive Stage where
  | never
  | ready
  | retiring
  | reserved

/-- `rescue != Reserved`, for a queue that can be rescued at all: nobody has asked for the thread. -/
def Unasked (stage : Stage) : Prop :=
  stage = .ready ∨ stage = .retiring

/-- `endRuntime`: the end of the runtime retires the workers of an open queue that nobody has rescued,
and they stay retired. -/
def Retires (stage : Stage) (closed : Prop) : Prop :=
  Unasked stage ∧ (closed → stage = .retiring)

/-- `takers` and `retiringKeepsCapacity`: a task can depend on a later submission until it
finishes (Pekko `actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:561-585`).
Outside retirement, the end of the runtime does not prevent the workers taking tasks. -/
def KeepsCapacity (stage : Stage) (running : Nat) : Prop :=
  stage ≠ .retiring ∨ 0 < running

/-- `lastLeft`: the queue is open, or a task waits in it. -/
def StillNeeded (closed : Prop) (waiting : Nat) : Prop :=
  closed → waiting ≠ 0

/-- `lastLeft`: the worker asks for the thread. -/
def AsksForThread (stage : Stage) (others : Nat) (closed : Prop) (waiting : Nat) : Prop :=
  others = 0 ∧ Unasked stage ∧ StillNeeded closed waiting

end QueueRescue.Spec
