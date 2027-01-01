/-
Proofs about `HostWaits` (`crates/actor/domain/src/io/host/host_waits.rs`) against `Spec.lean`, which is translated
from `crates/actor/adaptor-std/specs/boundary/std_io_kernel_queue_boundary.qnt` (#3875):

| `std_io_kernel_queue_boundary.qnt` | theorem |
|---|---|
| `change` | `change_refines` |
| `isDone`, `heldAfter` | `answered_refines` |
| `asked` | `ask_refines` |
| `found` | `ready_refines` |
| `limitOf` | `longest_refines` |
| `handedOver` | `hand_over_refines` |
| the invariant `contractKept` | `left_exactly_when_behind`, `accepted_changes_settle` |

No theorem has a premise. They hold for each of the 16 states, every new request, every change that a caller may
name (also one that the state does not ask for), every answer, and every `Duration`.
-/
import RestartHistory.Funs
import HostWaits.Spec

namespace HostWaits.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain HostWaits.Spec
open io.readiness io.host.host_answer io.host.host_waits io.host.wait_change io.host.wait_side

/-! ## The Rust values read as those of the Spec -/

def sidesOf (r : Readiness) : Sides := ⟨r.read, r.write⟩

def sideOf : WaitSide → Side
  | .Read => .input
  | .Write => .output

def changeOf : WaitChange → Change
  | .Keep => .keep
  | .Add => .add
  | .Remove => .remove

def answerOf : HostAnswer → Answer
  | .Accepted => .accepted
  | .Refused => .refused
  | .Missing => .missing

/-- The state of one socket, together with whether the queue has noted it as changed. -/
def groupOf (w : HostWaits) (isChanged : Bool) : Group := ⟨sidesOf w.waits, sidesOf w.held, isChanged⟩

/-! ## Each decision -/

/- The host is told of a side exactly when it waits for something else than what was asked. -/
theorem change_refines (w : HostWaits) (side : WaitSide) :
    HostWaits.change w side ⦃ c => changeOf c = (groupOf w false).change (sideOf side) ⦄ := by
  rcases w with ⟨⟨waitsRead, waitsWrite⟩, ⟨heldRead, heldWrite⟩⟩
  cases side <;> cases waitsRead <;> cases waitsWrite <;> cases heldRead <;> cases heldWrite <;>
    simp [HostWaits.change, WP.spec_ok, changeOf, groupOf, sidesOf, sideOf, Group.change, Sides.get, Spec.change]

/- A new request takes the place of the old one. What the host waits for stays, and the socket counts as changed
   when the request is another one. -/
theorem ask_refines (w : HostWaits) (waits : Readiness) (wasChanged : Bool) :
    HostWaits.ask w waits ⦃ r =>
      groupOf r.2 (wasChanged || r.1) = (groupOf w wasChanged).asked (sidesOf waits) ⦄ := by
  rcases w with ⟨⟨waitsRead, waitsWrite⟩, held⟩
  rcases waits with ⟨read, write⟩
  cases waitsRead <;> cases waitsWrite <;> cases read <;> cases write <;>
    simp [HostWaits.ask, WP.spec_ok, groupOf, sidesOf, Group.asked]

/- An answer is about its side alone. The change is left exactly when it is not done. -/
theorem answered_refines (w : HostWaits) (side : WaitSide) (change : WaitChange) (answer : HostAnswer) :
    HostWaits.answered w side change answer ⦃ r =>
      r.1 = !isDone (changeOf change) (answerOf answer) ∧
      r.2.waits = w.waits ∧
      sidesOf r.2.held = (sidesOf w.held).set (sideOf side)
        (heldAfter ((sidesOf w.held).get (sideOf side)) (changeOf change) (answerOf answer)) ⦄ := by
  cases side <;> cases change <;> cases answer <;>
    simp [HostWaits.answered, WP.spec_ok, sidesOf, sideOf, changeOf, answerOf, isDone, heldAfter, Sides.get, Sides.set]

/- What the host tells of ends, and the other side goes on. -/
theorem ready_refines (w : HostWaits) (side : WaitSide) (isChanged : Bool) :
    HostWaits.ready w side ⦃ r => groupOf r isChanged = (groupOf w isChanged).foundSide (sideOf side) ⦄ := by
  cases side <;>
    simp [HostWaits.ready, WP.spec_ok, groupOf, sidesOf, sideOf, Group.foundSide, Sides.set]

private theorem retry_nanos : ∃ d, HostWaits.RETRY = ok d ∧ d.toNanos = retryNanos := by
  refine ⟨_, by simp only [HostWaits.RETRY, core.time.Duration.from_millis]; rfl, ?_⟩
  simp [core.time.Duration.toNanos, retryNanos]

private theorem partial_cmp_lt (a b : core.time.Duration) :
    core.cmp.PartialOrd.lt.trait_default core.time.Duration.Insts.CoreCmpPartialOrdDuration a b
      = ok (decide (a.toNanos < b.toNanos)) := by
  have ha := a.nanos_lt
  have hb := b.nanos_lt
  simp only [core.cmp.PartialOrd.lt.trait_default, core.cmp.PartialOrd.lt.default,
    core.cmp.PartialOrd.lt_body, core.time.Duration.Insts.CoreCmpPartialOrdDuration.partial_cmp,
    bind_tc_ok]
  congr 1
  rw [decide_eq_decide]
  unfold core.time.Duration.toNanos
  split_ifs <;> simp <;> scalar_tac

/- A wait lasts as long as it was given when nothing is left, and no longer than 10 ms otherwise. A shorter limit
   stays as it is. -/
theorem longest_refines (limit : core.time.Duration) (isLeft : Bool) :
    HostWaits.longest limit isLeft ⦃ d => d.toNanos = (limitOf isLeft).nanos limit.toNanos ⦄ := by
  obtain ⟨retry, hretry, hnanos⟩ := retry_nanos
  cases isLeft
  · simp [HostWaits.longest, WP.spec_ok, limitOf, Limit.nanos]
  · simp only [HostWaits.longest, hretry, partial_cmp_lt, limitOf, Limit.nanos, ite_true, ← hnanos]
    by_cases h : retry.toNanos < limit.toNanos
    · simp [h, WP.spec_ok, Nat.min_eq_right (Nat.le_of_lt h)]
    · simp [h, WP.spec_ok, Nat.min_eq_left (Nat.le_of_not_lt h)]

/-! ## One wait -/

/-- `SocketSet::hand_over` for one socket: both changes are read first, and then each answer is noted. -/
def handOver (w : HostWaits) (input output : HostAnswer) : Result (Bool × HostWaits) := do
  let first ← HostWaits.change w .Read
  let second ← HostWaits.change w .Write
  let (isInputLeft, w1) ← HostWaits.answered w .Read first input
  let (isOutputLeft, w2) ← HostWaits.answered w1 .Write second output
  ok (isInputLeft || isOutputLeft, w2)

/- The extracted decisions together take the step of the model. -/
theorem hand_over_refines (w : HostWaits) (wasChanged : Bool) (input output : HostAnswer) :
    handOver w input output ⦃ r =>
      groupOf r.2 r.1 = (groupOf w wasChanged).handedOver ⟨answerOf input, answerOf output⟩ ⦄ := by
  rcases w with ⟨⟨waitsRead, waitsWrite⟩, ⟨heldRead, heldWrite⟩⟩
  cases waitsRead <;> cases waitsWrite <;> cases heldRead <;> cases heldWrite <;> cases input <;> cases output <;>
    simp [handOver, HostWaits.change, HostWaits.answered, WP.spec_ok, groupOf, sidesOf, answerOf,
      Group.handedOver, Group.change, Sides.get, Spec.change, isDone, heldAfter]

/- A change is left exactly when the host still waits for something else than what was asked. So no refusal is
   forgotten, and no wait is short without a reason. -/
theorem left_exactly_when_behind (w : HostWaits) (input output : HostAnswer) :
    handOver w input output ⦃ r => r.2.waits = w.waits ∧ (r.1 = true ↔ r.2.held ≠ w.waits) ⦄ := by
  rcases w with ⟨⟨waitsRead, waitsWrite⟩, ⟨heldRead, heldWrite⟩⟩
  cases waitsRead <;> cases waitsWrite <;> cases heldRead <;> cases heldWrite <;> cases input <;> cases output <;>
    simp [handOver, HostWaits.change, HostWaits.answered, WP.spec_ok]

/- A host that makes every change waits for exactly what was asked, whatever it waited for before. -/
theorem accepted_changes_settle (w : HostWaits) :
    handOver w .Accepted .Accepted ⦃ r => r = (false, ⟨w.waits, w.waits⟩) ⦄ := by
  rcases w with ⟨⟨waitsRead, waitsWrite⟩, ⟨heldRead, heldWrite⟩⟩
  cases waitsRead <;> cases waitsWrite <;> cases heldRead <;> cases heldWrite <;>
    simp [handOver, HostWaits.change, HostWaits.answered, WP.spec_ok]

end HostWaits.Proofs
