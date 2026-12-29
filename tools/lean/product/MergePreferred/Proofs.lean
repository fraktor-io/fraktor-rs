/-
The decisions of `MergePreferred` over every count, for the definitions
`preferredArrived`, `preferredEmitted` and `firstArrived` of
crates/stream/kernel/specs/interface/merge_preferred_contract.qnt.
Line numbers refer to stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala
of Apache Pekko v2.0.0. The emit queue is proven in StreamDomain/EmitQueue.lean.
-/
import MergePreferred.Funs

namespace MergePreferred.Proofs

open Aeneas Aeneas.Std Result
open fraktor_stream_domain.graph_ops.merge_preferred.after_preferred
open fraktor_stream_domain.graph_ops.merge_preferred.preferred_emissions

/-- Graph.scala:262. -/
def maxEmitting : Nat := 2

theorem one_more (n : U32) (h : n.val < U32.max) : ∃ m, n + 1#u32 = ok m ∧ m.val = n.val + 1 := by
  have spec : n + 1#u32 ⦃ m => m.val = n.val + 1 ⦄ := by
    step as ⟨ m, hm ⟩
    exact hm
  cases sum : n + 1#u32 <;> simp_all

theorem one_less (n : U32) (h : 0 < n.val) : ∃ m, n - 1#u32 = ok m ∧ m.val = n.val - 1 := by
  have spec : n - 1#u32 ⦃ m => m.val = n.val - 1 ⦄ := by
    step as ⟨ m, hm ⟩
    scalar_tac
  cases difference : n - 1#u32 <;> simp_all

/-- Graph.scala:269-274. A preferred element is blocked exactly when two of them are being emitted,
and otherwise it counts as one more. -/
theorem start_follows_the_limit (s : PreferredEmissions) :
    (s.emitting.val < maxEmitting →
      ∃ s', PreferredEmissions.start s = ok (some s') ∧ s'.emitting.val = s.emitting.val + 1) ∧
    (maxEmitting ≤ s.emitting.val → PreferredEmissions.start s = ok none) := by
  unfold PreferredEmissions.start PreferredEmissions.MAX_EMITTING maxEmitting
  constructor
  · intro h
    have hlt : s.emitting < 2#u32 := by scalar_tac
    simp only [hlt, ↓reduceIte]
    have ⟨i, hi, hv⟩ := one_more s.emitting (by scalar_tac)
    exact ⟨⟨i⟩, by simp [hi], hv⟩
  · intro h
    have hge : ¬ s.emitting < 2#u32 := by scalar_tac
    simp [hge]

/-- Graph.scala:279-283. The next preferred element goes first, and the secondary inputs have their
turn exactly when no preferred element is left. -/
theorem emitted_chooses_the_next_input (s : PreferredEmissions) (available : Bool) :
    ∃ s', PreferredEmissions.on_emitted s available =
        ok (s', if available then .EmitPreferred
          else if s.emitting.val ≤ 1 then .EmitSecondary else .Wait) ∧
      s'.emitting.val = s.emitting.val - 1 := by
  unfold PreferredEmissions.on_emitted
  by_cases h : s.emitting = 0#u32
  · cases available <;> simp [h]
  · have ⟨i, hi, hv⟩ := one_less s.emitting (by scalar_tac)
    refine ⟨⟨i⟩, ?_, by scalar_tac⟩
    by_cases hz : i = 0#u32
    · have : s.emitting.val ≤ 1 := by scalar_tac
      cases available <;> simp_all
    · have : ¬ s.emitting.val ≤ 1 := by scalar_tac
      cases available <;> simp_all

/-- Graph.scala:302-307. A secondary element is blocked exactly while a preferred one is being
emitted. -/
theorem secondary_is_blocked_iff_a_preferred_is_emitting (s : PreferredEmissions) :
    PreferredEmissions.blocks_secondary s = ok (decide (0 < s.emitting.val)) := by
  simp [PreferredEmissions.blocks_secondary]

/-- The counts that the stage can reach once it took `taken` preferred elements from the input and
the receiver got `sent` of them (Graph.scala:273-283). -/
inductive Reaches : PreferredEmissions → Nat → Nat → Prop
  | new {s} (h : PreferredEmissions.new = ok s) : Reaches s 0 0
  | start {s s' taken sent} (r : Reaches s taken sent)
      (h : PreferredEmissions.start s = ok (some s')) : Reaches s' (taken + 1) sent
  | emitted {s s' next taken sent available} (r : Reaches s taken sent) (waits : sent < taken)
      (h : PreferredEmissions.on_emitted s available = ok (s', next)) : Reaches s' taken (sent + 1)

/-- Graph.scala:256-283. The count is the number of preferred elements that wait, at most two. -/
theorem count_is_the_waiting_preferred_elements {s : PreferredEmissions} {taken sent : Nat}
    (r : Reaches s taken sent) : s.emitting.val + sent = taken ∧ s.emitting.val ≤ maxEmitting := by
  induction r with
  | new h =>
    simp only [PreferredEmissions.new, ok.injEq] at h
    subst h
    simp
  | @start s s' taken sent _ h ih =>
    by_cases hlt : s.emitting.val < maxEmitting
    · obtain ⟨t, ht, hv⟩ := (start_follows_the_limit s).1 hlt
      rw [ht] at h
      simp only [ok.injEq, Option.some.injEq] at h
      subst h
      scalar_tac
    · rw [(start_follows_the_limit s).2 (Nat.le_of_not_lt hlt)] at h
      simp at h
  | @emitted s s' next taken sent available _ waits h ih =>
    obtain ⟨t, ht, hv⟩ := emitted_chooses_the_next_input s available
    rw [ht] at h
    simp only [ok.injEq, Prod.mk.injEq] at h
    obtain ⟨h, _⟩ := h
    subst h
    scalar_tac

/-- Graph.scala:281-282. The secondary inputs get their turn only once the receiver has every preferred
element that the stage took, and no other waits at the input. -/
theorem secondary_goes_only_after_every_preferred {s s' : PreferredEmissions} {taken sent : Nat}
    {available : Bool} (r : Reaches s taken sent) (waits : sent < taken)
    (h : PreferredEmissions.on_emitted s available = ok (s', .EmitSecondary)) :
    sent + 1 = taken ∧ available = false := by
  have ⟨count, _⟩ := count_is_the_waiting_preferred_elements r
  obtain ⟨t, ht, _⟩ := emitted_chooses_the_next_input s available
  rw [ht] at h
  cases available
  · by_cases hle : s.emitting.val ≤ 1
    · exact ⟨by scalar_tac, rfl⟩
    · simp [hle] at h
  · simp at h

end MergePreferred.Proofs
