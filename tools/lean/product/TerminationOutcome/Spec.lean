/-
What the end of an actor system comes to, translated from the Quint model
`crates/actor/kernel/specs/interface/termination_callback_end_contract.qnt` (#3999). The model
follows the chain of `andThen` that Pekko v2.0.0 builds from the termination callbacks
(`ActorSystem.scala:1335-1363`) and its `reportFailure` (`AbstractDispatcher.scala:220-224`).

What is translated:

| `termination_callback_end_contract.qnt` | here |
|---|---|
| `SCHEDULER` and the names of the callbacks | `Source` |
| `Outcome` | `Outcome` |
| `handler`, `schedulerFails` and `registered` of `State`, and `FAILING` | `System` |
| `reversed` | `List.reverse` |
| `failing` | `System.failing` |
| `outcomeAfter` of the callbacks that ran | `System.outcomeAfter` |
| `outcome` of `driven` | `System.driven` |
| `onlyHandlerPanicFailsTheEnd` | `System.OnlyHandlerPanicFails` |

The model has callbacks with fixed names, two of which throw. Here the names are of any type, and
any of them may throw. `System.raised` is not in the model: it lists, in order, the reports at which
the handler throws, which is what the code under proof is told.
-/

namespace TerminationOutcome.Spec

/-- What a failed report is about: a callback, or the scheduler that stops behind them. -/
inductive Source (Name : Type) where
  | callback (name : Name)
  | scheduler

/-- `Outcome`. Its `CallbackPanic` stands only in a mutant: no system comes to it. -/
inductive Outcome (Name : Type) where
  | pending
  | completed
  | handlerPanic (source : Source Name)

/-- The fields of `State` that the outcome reads. -/
structure System (Name : Type) where
  /-- `handler == Panicking`. -/
  handlerPanics : Bool
  /-- `schedulerFails`. -/
  schedulerFails : Bool
  /-- `registered`: the callbacks, the first registered first. -/
  registered : List Name
  /-- `name.in(FAILING)`. -/
  throws : Name → Bool

namespace System

variable {Name : Type}

/-- `failing`: the callbacks that throw, in the order of `names`. -/
def failing (s : System Name) (names : List Name) : List Name :=
  names.filter s.throws

/-- `outcomeAfter` of the callbacks in the order in which they ran. -/
def outcomeAfter (s : System Name) (ran : List Name) : Outcome Name :=
  if s.handlerPanics = false then .completed
  else if s.schedulerFails then .handlerPanic .scheduler
  else match (s.failing ran).getLast? with
    | none => .completed
    | some name => .handlerPanic (.callback name)

/-- `outcome` of `driven`: an end comes only while the outcome is `Pending`, and the callbacks run
in the reverse order. -/
def driven (s : System Name) (before : Outcome Name) : Outcome Name :=
  match before with
  | .pending => s.outcomeAfter s.registered.reverse
  | .completed => .completed
  | .handlerPanic source => .handlerPanic source

/-- `onlyHandlerPanicFailsTheEnd`, for the callbacks as they were registered. -/
def OnlyHandlerPanicFails (s : System Name) : Outcome Name → Prop
  | .pending => True
  | .completed =>
    s.handlerPanics = false ∨ (s.schedulerFails = false ∧ s.failing s.registered = [])
  | .handlerPanic .scheduler => s.handlerPanics = true ∧ s.schedulerFails = true
  | .handlerPanic (.callback name) =>
    s.handlerPanics = true ∧ s.schedulerFails = false ∧
      (s.failing s.registered).head? = some name

/-- The reports at which the handler throws, in order: one for each callback that throws, and one
for a scheduler that fails to stop behind them. -/
def raised (s : System Name) : List (Source Name) :=
  if s.handlerPanics then
    (s.failing s.registered.reverse).map .callback ++
      (if s.schedulerFails then [.scheduler] else [])
  else []

end System

end TerminationOutcome.Spec
