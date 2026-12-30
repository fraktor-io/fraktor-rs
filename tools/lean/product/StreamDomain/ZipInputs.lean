/-
When `ZipWith` calls its function and when it completes, proved for every number of inputs and every sequence
of pushes, pulls, completions, results and dropped elements that the stage reaches, for the definitions of
crates/stream/kernel/specs/interface/zip_with_contract.qnt. Line numbers refer to
stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template of Apache Pekko
v2.0.0.

| Theorem | Quint invariant / action / operator |
|---|---|
| `counts_follow_the_inputs` | `arrived`, `pairsStayAligned` |
| `calls_the_function_iff_demand_and_every_input` | `pushed`, `aFullPairIsServedAtOnce` |
| `calls_the_function_iff_pending_is_zero` | `pushed` |
| `push_takes_one_from_pending`, `pull_adds_every_input_to_pending` | `arrived`, `afterAsk` |
| `result_uses_up_the_demand`, `dropped_elements_leave_the_demand` | `emitted`, `pairDropped`, `everyDemandGetsOneElement` |
| `completes_with_an_input_without_element` | `inputFinished`, `completesWithAnExhaustedInput` |
| `an_ended_input_still_has_its_element` | `goesOn`, `completesWithAnExhaustedInput` |
-/
import StreamDomain.Types
import StreamDomain.Funs
import StreamDomain.TimerNumbers

namespace StreamDomain.Proofs.ZipWith

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev ZipInputs := graph_ops.zip_with.zip_inputs.ZipInputs

/-- `var pending` (line 48): the inputs of each demand less one for each element that waits. -/
def pending (s : ZipInputs) : Int :=
  (if s.demanded then (s.ports.val : Int) else 0) - s.waiting.val

/-- What the stage knows after some signals: the inputs whose element waits, whether the output waits for a
result, and whether an input completed. -/
structure Signals where
  waiting : Finset Nat
  demand : Bool
  ended : Bool

/-- The states of a stage with `ports` inputs. An input pushes only while no element of it waits, because the
stage pulls it after it took the element (lines 65, 73, 79), and the output pulls only once per result. The
function is called as soon as nothing is missing (lines 88, 102), so no other signal comes in between. -/
inductive Reaches (ports : U8) : ZipInputs → Signals → Prop
  | start {s} (h : graph_ops.zip_with.zip_inputs.ZipInputs.new ports = ok s) :
      Reaches ports s ⟨∅, false, false⟩
  | push {s s' g} (r : Reaches ports s g) (port : Nat) (known : port < ports.val) (pulled : port ∉ g.waiting)
      (h : graph_ops.zip_with.zip_inputs.ZipInputs.on_push s = ok s') :
      Reaches ports s' { g with waiting := insert port g.waiting }
  | pull {s s' g} (r : Reaches ports s g) (once : g.demand = false)
      (h : graph_ops.zip_with.zip_inputs.ZipInputs.on_pull s = ok s') :
      Reaches ports s' { g with demand := true }
  | finish {s s' g} (r : Reaches ports s g) (port : Nat)
      (h : graph_ops.zip_with.zip_inputs.ZipInputs.on_upstream_finish s (decide (port ∈ g.waiting)) =
        ok (some s')) :
      Reaches ports s' { g with ended := true }
  | emitted {s s' g} (r : Reaches ports s g)
      (ready : graph_ops.zip_with.zip_inputs.ZipInputs.is_ready s = ok true)
      (h : graph_ops.zip_with.zip_inputs.ZipInputs.on_emitted s = ok (some s')) :
      Reaches ports s' { g with waiting := ∅, demand := false }
  | dropped {s s' g} (r : Reaches ports s g)
      (ready : graph_ops.zip_with.zip_inputs.ZipInputs.is_ready s = ok true)
      (h : graph_ops.zip_with.zip_inputs.ZipInputs.on_dropped s = ok (some s')) :
      Reaches ports s' { g with waiting := ∅ }

private theorem same_count {a b : U8} (h : a.val = b.val) : a = b := by
  scalar_tac

/-- Line 87, for every state: one more element waits, and never more than there are inputs. -/
theorem push_counts_one_more (s : ZipInputs) :
    ∃ s', graph_ops.zip_with.zip_inputs.ZipInputs.on_push s = ok s' ∧
      s'.waiting.val = min (s.waiting.val + 1) s.ports.val ∧
      s'.ports = s.ports ∧ s'.demanded = s.demanded ∧ s'.will_shut_down = s.will_shut_down := by
  unfold graph_ops.zip_with.zip_inputs.ZipInputs.on_push
  by_cases h : s.waiting < s.ports
  · obtain ⟨w, sum, hw⟩ : ∃ w, s.waiting + 1#u8 = ok w ∧ w.val = s.waiting.val + 1 := by
      apply ok_of_spec
      step as ⟨ w, hw ⟩
      exact hw
    refine ⟨{ s with waiting := w }, by simp [h, sum], ?_, rfl, rfl, rfl⟩
    show w.val = _
    scalar_tac
  · refine ⟨{ s with waiting := s.ports }, by simp [h], ?_, rfl, rfl, rfl⟩
    show s.ports.val = _
    scalar_tac

/-- Lines 71 and 62: the stage completes behind the elements exactly when an input completed. -/
private theorem goes_on_iff_no_input_ended (s : ZipInputs) (demanded : Bool) :
    graph_ops.zip_with.zip_inputs.ZipInputs.after_elements s demanded =
      ok (if s.will_shut_down then none else some { s with waiting := 0#u8, demanded }) := by
  unfold graph_ops.zip_with.zip_inputs.ZipInputs.after_elements
  cases s.will_shut_down <;> rfl

/-- The count, the demand and the end stand for the signals that arrived. -/
theorem counts_follow_the_inputs {ports : U8} {s : ZipInputs} {g : Signals} (r : Reaches ports s g) :
    s.ports = ports ∧ s.waiting.val = g.waiting.card ∧ g.waiting ⊆ Finset.range ports.val ∧
      s.demanded = g.demand ∧ s.will_shut_down = g.ended := by
  induction r with
  | start h =>
    simp only [graph_ops.zip_with.zip_inputs.ZipInputs.new, ok.injEq] at h
    subst h
    simp
  | @push s s' g _ port known pulled h ih =>
    obtain ⟨hp, hw, hsub, hd, he⟩ := ih
    obtain ⟨t, ht, hv, tp, td, te⟩ := push_counts_one_more s
    rw [ht, ok.injEq] at h
    subst h
    have grown : insert port g.waiting ⊆ Finset.range ports.val :=
      Finset.insert_subset (Finset.mem_range.mpr known) hsub
    have card := Finset.card_insert_of_notMem pulled
    have bound := Finset.card_le_card grown
    rw [Finset.card_range] at bound
    refine ⟨tp.trans hp, ?_, grown, td.trans hd, te.trans he⟩
    rw [hv, hw, hp, ← card]
    exact min_eq_left bound
  | @pull s s' g _ _ h ih =>
    simp only [graph_ops.zip_with.zip_inputs.ZipInputs.on_pull, ok.injEq] at h
    subst h
    exact ⟨ih.1, ih.2.1, ih.2.2.1, rfl, ih.2.2.2.2⟩
  | @finish s s' g _ port h ih =>
    unfold graph_ops.zip_with.zip_inputs.ZipInputs.on_upstream_finish at h
    by_cases waits : port ∈ g.waiting
    · simp only [waits, decide_true, ↓reduceIte, ok.injEq, Option.some.injEq] at h
      subst h
      exact ⟨ih.1, ih.2.1, ih.2.2.1, ih.2.2.2.1, rfl⟩
    · simp [waits] at h
  | @emitted s s' g _ _ h ih =>
    rw [graph_ops.zip_with.zip_inputs.ZipInputs.on_emitted, goes_on_iff_no_input_ended] at h
    cases e : s.will_shut_down <;> simp [e] at h
    subst h
    exact ⟨ih.1, by simp, by simp, rfl, e.symm.trans ih.2.2.2.2⟩
  | @dropped s s' g _ _ h ih =>
    rw [graph_ops.zip_with.zip_inputs.ZipInputs.on_dropped, goes_on_iff_no_input_ended] at h
    cases e : s.will_shut_down <;> simp [e] at h
    subst h
    exact ⟨ih.1, by simp, by simp, ih.2.2.2.1, e.symm.trans ih.2.2.2.2⟩

/-- Lines 88 and 102: the function gets the elements exactly when the output waits and an element of every
input waits. -/
theorem calls_the_function_iff_demand_and_every_input {ports : U8} {s : ZipInputs} {g : Signals}
    (r : Reaches ports s g) :
    graph_ops.zip_with.zip_inputs.ZipInputs.is_ready s =
      ok (decide (g.demand = true ∧ g.waiting = Finset.range ports.val)) := by
  obtain ⟨hp, hw, hsub, hd, _⟩ := counts_follow_the_inputs r
  have full : s.waiting = s.ports ↔ g.waiting = Finset.range ports.val := by
    constructor
    · intro h
      apply Finset.eq_of_subset_of_card_le hsub
      rw [Finset.card_range, ← hw, h, hp]
    · intro h
      exact same_count (by rw [hw, h, Finset.card_range, hp])
  unfold graph_ops.zip_with.zip_inputs.ZipInputs.is_ready
  rw [hd]
  cases g.demand
  · simp
  · exact congrArg ok (decide_eq_decide.mpr ⟨fun e => ⟨rfl, full.mp e⟩, fun e => full.mpr e.2⟩)

/-- Line 87: `pending -= 1`. -/
theorem push_takes_one_from_pending {ports : U8} {s s' : ZipInputs} {g : Signals} (r : Reaches ports s g)
    (port : Nat) (known : port < ports.val) (pulled : port ∉ g.waiting)
    (h : graph_ops.zip_with.zip_inputs.ZipInputs.on_push s = ok s') : pending s' = pending s - 1 := by
  obtain ⟨_, hw, _, hd, _⟩ := counts_follow_the_inputs r
  obtain ⟨hp', hw', _, hd', _⟩ := counts_follow_the_inputs (r.push port known pulled h)
  obtain ⟨hp, _⟩ := counts_follow_the_inputs r
  rw [Finset.card_insert_of_notMem pulled] at hw'
  unfold pending
  rw [hw', hw, hd', hd, hp', hp]
  push_cast
  ring

/-- Line 101: `pending += shape.inlets.size`. -/
theorem pull_adds_every_input_to_pending {ports : U8} {s s' : ZipInputs} {g : Signals} (r : Reaches ports s g)
    (once : g.demand = false) (h : graph_ops.zip_with.zip_inputs.ZipInputs.on_pull s = ok s') :
    pending s' = pending s + ports.val := by
  obtain ⟨hp, _, _, hd, _⟩ := counts_follow_the_inputs r
  simp only [graph_ops.zip_with.zip_inputs.ZipInputs.on_pull, ok.injEq] at h
  subst h
  simp only [pending, hd, once, hp, ↓reduceIte, Bool.false_eq_true]
  ring

/-- Lines 88 and 102: `if (pending == 0) pushAll()`, which Pekko asks after a push (an element waits) and after
a pull (the output waits). -/
theorem calls_the_function_iff_pending_is_zero {ports : U8} {s : ZipInputs} {g : Signals}
    (r : Reaches ports s g) (signalled : g.demand = true ∨ g.waiting.Nonempty) :
    graph_ops.zip_with.zip_inputs.ZipInputs.is_ready s = ok (decide (pending s = 0)) := by
  obtain ⟨_, hw, _, hd, _⟩ := counts_follow_the_inputs r
  unfold graph_ops.zip_with.zip_inputs.ZipInputs.is_ready pending
  cases h : g.demand
  · have some_wait : 0 < g.waiting.card := Finset.card_pos.mpr (by simpa [h] using signalled)
    have : ¬ s.waiting.val = 0 := by rw [hw]; exact Nat.pos_iff_ne_zero.mp some_wait
    simp [hd, h, this]
  · have : s.waiting = s.ports ↔ (s.ports.val : Int) - s.waiting.val = 0 := by
      constructor
      · intro e
        rw [e]
        exact sub_self _
      · intro e
        exact same_count (Int.ofNat_inj.mp (sub_eq_zero.mp e)).symm
    simp [hd, h, this]

/-- Lines 71-75: the result used up the demand. The stage completes if an input completed, and otherwise no
element waits any more and `pending` is zero. -/
theorem result_uses_up_the_demand (s : ZipInputs) :
    ∃ next, graph_ops.zip_with.zip_inputs.ZipInputs.on_emitted s = ok next ∧
      (next = none ↔ s.will_shut_down = true) ∧
      ∀ s', next = some s' → pending s' = 0 ∧ s'.waiting.val = 0 ∧ s'.demanded = false := by
  rw [graph_ops.zip_with.zip_inputs.ZipInputs.on_emitted, goes_on_iff_no_input_ended]
  refine ⟨_, rfl, ?_, ?_⟩ <;> cases s.will_shut_down <;> simp [pending]

/-- Lines 61-67: when the decider goes on, the output still waits, so `pending` is every input again. The
stage completes if an input completed. -/
theorem dropped_elements_leave_the_demand {ports : U8} {s : ZipInputs} {g : Signals} (r : Reaches ports s g)
    (ready : graph_ops.zip_with.zip_inputs.ZipInputs.is_ready s = ok true) :
    ∃ next, graph_ops.zip_with.zip_inputs.ZipInputs.on_dropped s = ok next ∧
      (next = none ↔ g.ended = true) ∧
      ∀ s', next = some s' → pending s' = ports.val ∧ s'.waiting.val = 0 ∧ s'.demanded = true := by
  obtain ⟨hp, _, _, hd, he⟩ := counts_follow_the_inputs r
  rw [calls_the_function_iff_demand_and_every_input r] at ready
  have demand : g.demand = true := by
    simp only [ok.injEq, decide_eq_true_eq] at ready
    exact ready.1
  rw [graph_ops.zip_with.zip_inputs.ZipInputs.on_dropped, goes_on_iff_no_input_ended, he, hd, demand]
  refine ⟨_, rfl, ?_, ?_⟩ <;> cases g.ended <;> simp [pending, hp]

/-- Line 92: a completed input completes the stage exactly when none of its elements waits. -/
theorem completes_with_an_input_without_element (s : ZipInputs) (element_waits : Bool) :
    ∃ next, graph_ops.zip_with.zip_inputs.ZipInputs.on_upstream_finish s element_waits = ok next ∧
      (next = none ↔ element_waits = false) ∧ ∀ s', next = some s' → s'.will_shut_down = true := by
  unfold graph_ops.zip_with.zip_inputs.ZipInputs.on_upstream_finish
  cases element_waits <;> simp

/-- Line 49: a stage that goes on after an input completed still has an element of that input, so it completes
with the next call of the function and without one more pull. -/
theorem an_ended_input_still_has_its_element {ports : U8} {s : ZipInputs} {g : Signals}
    (r : Reaches ports s g) (ended : g.ended = true) : g.waiting.Nonempty := by
  induction r with
  | start _ => simp at ended
  | push _ port _ _ _ _ => exact Finset.insert_nonempty port _
  | pull _ _ _ ih => exact ih ended
  | @finish s s' g _ port h _ =>
    by_cases waits : port ∈ g.waiting
    · exact ⟨port, waits⟩
    · simp [graph_ops.zip_with.zip_inputs.ZipInputs.on_upstream_finish, waits] at h
  | @emitted s s' g r _ h _ =>
    have he := (counts_follow_the_inputs r).2.2.2.2
    rw [graph_ops.zip_with.zip_inputs.ZipInputs.on_emitted, goes_on_iff_no_input_ended, he] at h
    simp [show g.ended = true from ended] at h
  | @dropped s s' g r _ h _ =>
    have he := (counts_follow_the_inputs r).2.2.2.2
    rw [graph_ops.zip_with.zip_inputs.ZipInputs.on_dropped, goes_on_iff_no_input_ended, he] at h
    simp [show g.ended = true from ended] at h

end StreamDomain.Proofs.ZipWith
