/-
Proofs about `SelectorCapacity` (`crates/actor/domain/src/io/selector_capacity.rs`) against `Spec.lean`.

Every theorem holds for every state and every number of retries: no limit, the limit zero, more places
taken than there are, and the largest numbers. So no operation panics.
-/
import IoSelection.Funs
import IoSelection.Spec

namespace IoSelection.Capacity

open Aeneas Aeneas.Std Result fraktor_actor_domain IoSelection.Spec
open io.selector_capacity io.capacity_verdict

/-- The answer that a verdict stands for. -/
def answerOf : CapacityVerdict → Answer
  | .Start => .start
  | .Retry left => .retry left.val
  | .Refuse => .refuse

/-- The limit as a number. -/
def limitOf (s : SelectorCapacity) : Option Nat := s.limit.map (·.val)

private theorem u32_saturating_sub_val (x y : U32) :
    (core.num.U32.saturating_sub x y).val = x.val - y.val := by
  simp only [core.num.U32.saturating_sub, UScalar.saturating_sub, UScalar.val, BitVec.toNat_ofNat]
  have hmax : Max.max 0 (x.bv.toNat - y.bv.toNat) = x.bv.toNat - y.bv.toNat :=
    Nat.max_eq_right (Nat.zero_le _)
  rw [hmax]
  exact Nat.mod_eq_of_lt (by scalar_tac)

/- Informal: a new handler has no worker, so it keeps every limit. -/
theorem new_keeps_capacity (limit : Option U32) :
    SelectorCapacity.new limit ⦃ s =>
      s.limit = limit ∧ s.taken.val = 0 ∧ CapacityIsKept (limitOf s) s.taken.val ⦄ := by
  simp [SelectorCapacity.new, CapacityIsKept, WP.spec_ok]

/- Informal: the three branches of `spawnChildWithCapacityProtection`. -/
theorem admit_refines (s : SelectorCapacity) (retries : U32) :
    SelectorCapacity.admit s retries ⦃ verdict _ =>
      Answers (limitOf s) s.taken.val retries.val (answerOf verdict) ⦄ := by
  obtain ⟨limit, taken⟩ := s
  unfold SelectorCapacity.admit
  cases limit with
  | none => simp [WP.spec_ok, Answers, HasPlace, limitOf, answerOf]
  | some limit =>
    dsimp only
    split
    · step as ⟨next, hnext⟩
      have hroom : taken.val < limit.val := by scalar_tac
      simp [Answers, HasPlace, limitOf, answerOf, hroom]
    · have hfull : ¬ taken.val < limit.val := by scalar_tac
      split
      · step as ⟨left, hleft⟩
        have hsome : retries.val ≠ 0 := by scalar_tac
        simp [Answers, HasPlace, limitOf, answerOf, hfull, hleft, hsome]
      · have hnone : retries.val = 0 := by scalar_tac
        simp [WP.spec_ok, Answers, HasPlace, limitOf, answerOf, hfull, hnone]

/- Informal: a started worker takes one place of a limited handler; nothing else changes the count. -/
theorem admit_counts (s : SelectorCapacity) (retries : U32) :
    SelectorCapacity.admit s retries ⦃ verdict t =>
      t.limit = s.limit ∧
      (s.limit ≠ none → answerOf verdict = .start → t.taken.val = s.taken.val + 1) ∧
      (s.limit = none ∨ answerOf verdict ≠ .start → t.taken = s.taken) ⦄ := by
  obtain ⟨limit, taken⟩ := s
  unfold SelectorCapacity.admit
  cases limit with
  | none => simp [WP.spec_ok]
  | some limit =>
    dsimp only
    split
    · step as ⟨next, hnext⟩
      simp [answerOf, hnext]
    · split
      · step as ⟨left, hleft⟩
        simp [answerOf]
      · simp [WP.spec_ok, answerOf]

/- Informal: `capacityIsKept` holds after every command. -/
theorem admit_keeps_capacity (s : SelectorCapacity) (retries : U32)
    (h : CapacityIsKept (limitOf s) s.taken.val) :
    SelectorCapacity.admit s retries ⦃ _ t => CapacityIsKept (limitOf t) t.taken.val ⦄ := by
  obtain ⟨limit, taken⟩ := s
  unfold SelectorCapacity.admit
  cases limit with
  | none => simp [WP.spec_ok, CapacityIsKept, limitOf]
  | some limit =>
    dsimp only
    split
    · step as ⟨next, hnext⟩
      simp only [CapacityIsKept, limitOf, Option.map_some, Option.some.injEq, forall_eq'] at *
      scalar_tac
    · split
      · step as ⟨left, hleft⟩
        simpa using h
      · simpa [WP.spec_ok] using h

/- Informal: a worker that ends gives one place back (`io/SelectionHandler.scala:332-334`). -/
theorem release_gives_one_place_back (s : SelectorCapacity) :
    SelectorCapacity.release s ⦃ t =>
      t.limit = s.limit ∧ t.taken.val = s.taken.val - 1 ∧
      (CapacityIsKept (limitOf s) s.taken.val → CapacityIsKept (limitOf t) t.taken.val) ⦄ := by
  have hval := u32_saturating_sub_val s.taken 1#u32
  simp only [SelectorCapacity.release, lift, bind_ok, WP.spec_ok]
  refine ⟨trivial, by simpa using hval, fun h most hmost => ?_⟩
  have hkept := h most hmost
  scalar_tac

/- Informal: workers are counted exactly when there is a limit (`io/SelectionHandler.scala:376`). -/
theorem is_limited_iff (s : SelectorCapacity) :
    SelectorCapacity.is_limited s ⦃ limited => limited = true ↔ limitOf s ≠ none ⦄ := by
  obtain ⟨limit, taken⟩ := s
  cases limit <;> simp [SelectorCapacity.is_limited, limitOf, WP.spec_ok]

end IoSelection.Capacity
