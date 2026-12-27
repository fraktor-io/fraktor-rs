/-! How a worker of the fork-join pool chooses among the queues that are not its
own, translated from
`crates/actor/adaptor-std/specs/impl/std_fork_join_handover_impl.qnt` (#101):

| `std_fork_join_handover_impl.qnt` | here |
|---|---|
| `nextInTurn` | `nextInTurn` |
| `nextForeign`: the smaller stamp, then `outside` or `nextInTurn` | `ServedBefore` |

In the model a task from outside and one of a worker never have the same stamp.
`ServedBefore` gives the outside queue the lead there as well, so that it
decides between any two queues.
-/

namespace ForkJoinQueueChoice.Spec

/-- What a worker sees of a queue: the stamp of its oldest task and the worker
it belongs to, or `none` for the queue of the tasks from outside. -/
structure Queue where
  stamp : Nat
  worker : Option Nat

/-- `nextInTurn`: the first of `peers` after `served`, or the first of all when
none is left. -/
def nextInTurn (peers : List Nat) (served : Nat) : Option Nat :=
  let later := peers.filter (fun peer => decide (peer > served))
  (if later = [] then peers else later).min?

/-- Whether `nextForeign` takes `a` when `a` and `b` are the queues that wait. -/
def ServedBefore (served : Nat) (a b : Queue) : Prop :=
  a.stamp < b.stamp ∨ (a.stamp = b.stamp ∧
    match a.worker, b.worker with
    | none, some _ => True
    | some p, some q => p ≠ q ∧ nextInTurn [p, q] served = some p
    | _, none => False)

/-- How many slots have their turn before `peer` does, when the slots `0` to
`last` are served round and round and `served` was the latest. -/
def slotsBefore (last served peer : Nat) : Nat :=
  if served < peer then peer - served - 1 else last - served + peer

end ForkJoinQueueChoice.Spec
