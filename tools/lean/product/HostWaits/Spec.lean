/-
What a host that keeps its requests has to be told, translated from
`crates/actor/adaptor-std/specs/boundary/std_io_kernel_queue_boundary.qnt` (#3875):

| `std_io_kernel_queue_boundary.qnt` | here |
|---|---|
| `Sides` | `Sides` |
| `Change`, `Answer`, `Answers` | `Change`, `Answer`, `Answers` |
| `Limit` without `NotWaited`, which stands for no wait | `Limit` |
| the fields `waits`, `held` and `isChanged` of `State` | `Group` |
| `change` | `change` |
| `isDone`, `heldAfter` | `isDone`, `heldAfter` |
| `limitOf` | `limitOf` |
| `asked` | `asked` |
| `handedOver` | `handedOver` |
| `found`, for one side that is told | `foundSide` |

The model has no number for the limits. Its header gives the 10 ms of `Retry`.
-/
namespace HostWaits.Spec

/-- The input is a read or an accept, and the output is a write or the end of a connect. -/
inductive Side where
  | input | output
  deriving DecidableEq

structure Sides where
  input : Bool
  output : Bool
  deriving DecidableEq

def Sides.get (s : Sides) : Side → Bool
  | .input => s.input
  | .output => s.output

def Sides.set (s : Sides) (side : Side) (value : Bool) : Sides :=
  match side with
  | .input => { s with input := value }
  | .output => { s with output := value }

inductive Change where
  | keep | add | remove
  deriving DecidableEq

/-- What the kernel says to a change. `refused` is a receipt with an error, and `missing` is no receipt. -/
inductive Answer where
  | accepted | refused | missing
  deriving DecidableEq

structure Answers where
  input : Answer
  output : Answer

/-- The longest that a wait may last. -/
inductive Limit where
  | asAsked | retry

structure Group where
  waits : Sides
  held : Sides
  isChanged : Bool
  deriving DecidableEq

/-- The kernel is told of a side only when it waits for something else than what was asked. -/
def change (isAsked isHeld : Bool) : Change :=
  if isAsked = isHeld then .keep else if isAsked then .add else .remove

/-- A refused removal says that the kernel had nothing to remove. -/
def isDone : Change → Answer → Bool
  | .keep, _ => true
  | .add, answer => answer = .accepted
  | .remove, answer => answer ≠ .missing

/-- What the group believes of a side after the answer. -/
def heldAfter (isHeld : Bool) (wanted : Change) (answer : Answer) : Bool :=
  if wanted ≠ .keep ∧ isDone wanted answer then wanted = .add else isHeld

def limitOf (isLeft : Bool) : Limit := if isLeft then .retry else .asAsked

/-- The nanoseconds of `Retry`. -/
def retryNanos : Nat := 10 * 1000000

/-- The nanoseconds that a wait may last when it was given `allowed`. -/
def Limit.nanos (allowed : Nat) : Limit → Nat
  | .asAsked => allowed
  | .retry => min allowed retryNanos

def Group.asked (g : Group) (waits : Sides) : Group :=
  { g with waits := waits, isChanged := g.isChanged || waits ≠ g.waits }

def Group.change (g : Group) (side : Side) : Change := Spec.change (g.waits.get side) (g.held.get side)

/-- The kernel gets every change and answers it. -/
def Group.handedOver (g : Group) (answers : Answers) : Group :=
  { waits := g.waits
    held := {
      input := heldAfter g.held.input (g.change .input) answers.input
      output := heldAfter g.held.output (g.change .output) answers.output }
    isChanged := !isDone (g.change .input) answers.input || !isDone (g.change .output) answers.output }

/-- A side that the kernel tells of is neither asked for nor held any longer. -/
def Group.foundSide (g : Group) (side : Side) : Group :=
  { g with waits := g.waits.set side false, held := g.held.set side false }

end HostWaits.Spec
