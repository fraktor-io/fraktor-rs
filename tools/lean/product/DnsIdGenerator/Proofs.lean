import DnsIdGenerator.Generated
import DnsIdGenerator.Spec
/-
Proofs about the extracted enhanced double hash of `fraktor-actor-domain`.

Source: `crates/actor/adaptor-std/specs/interface/dns_id_generator_contract.qnt`, the helpers `seeded` and
`withDraw`. Every theorem holds for every pair of seeds and every count, those that wrap around included.
-/

namespace DnsIdGenerator.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain DnsIdGenerator.Spec
open dns.enhanced_double_hash

/-- The numbers of the contract that a hash stands for. -/
def numbersOf (hash : EnhancedDoubleHash) : Numbers :=
  { index := hash.index.val, increment := hash.increment.val, count := hash.count.val }

/-- `seeded`: a new hash has its two seeds and counts from one. -/
theorem new_refines (index increment : I64) :
    EnhancedDoubleHash.new index increment
      ⦃ hash => numbersOf hash = seeded index.val increment.val ⦄ := by
  simp [EnhancedDoubleHash.new, WP.spec_ok, numbersOf, seeded]

/-- `withDraw`: the id is the low half word of the index (`:83`). -/
theorem id_refines (hash : EnhancedDoubleHash) :
    EnhancedDoubleHash.id hash ⦃ id => id.val = short hash.index.val ⦄ := by
  simp only [EnhancedDoubleHash.id, WP.spec_ok, IScalar.cast_val_eq, short]
  rfl

/-- `withDraw`: the numbers move as in Pekko, also when they leave the range of a `Long`. -/
theorem next_refines (hash : EnhancedDoubleHash) :
    EnhancedDoubleHash.next hash ⦃ next => numbersOf next = moved (numbersOf hash) ⦄ := by
  simp only [EnhancedDoubleHash.next, lift, bind_ok, WP.spec_ok, numbersOf, moved, long]
  rw [core.num.I64.wrapping_sub_val_eq, core.num.I64.wrapping_sub_val_eq,
    core.num.I64.wrapping_add_val_eq]
  rfl

/-- The hash after some draws. -/
def drawn : Nat → EnhancedDoubleHash → Result EnhancedDoubleHash
  | 0, hash => ok hash
  | draws + 1, hash => do
    let before ← drawn draws hash
    EnhancedDoubleHash.next before

/-- A number and the `Long` that it wraps around to are the same modulo 2^64. -/
theorem long_modEq (number : Int) : long number ≡ number [ZMOD 2 ^ 64] := by
  unfold long
  exact Int.bmod_emod

/-- Equal numbers are the same modulo 2^64. -/
theorem modEq_of_eq {x y : Int} (h : x = y) : x ≡ y [ZMOD 2 ^ 64] := h ▸ Int.ModEq.refl x

/-- Numbers that are the same modulo 2^64 have the same low half word. -/
theorem short_of_modEq {x y : Int} (h : x ≡ y [ZMOD 2 ^ 64]) : short x = short y := by
  have hShort : x ≡ y [ZMOD 2 ^ 16] := h.of_dvd (by decide)
  unfold short
  rw [← Int.emod_bmod (x := x), ← Int.emod_bmod (x := y)]
  exact congrArg (fun rest => Int.bmod rest (2 ^ 16)) hShort

/-- After some draws, each number is the one that the sums give, modulo 2^64. -/
theorem drawn_modEq (draws : Nat) (hash : EnhancedDoubleHash) (hCount : hash.count.val = 1) :
    drawn draws hash
      ⦃ after =>
        after.index.val ≡ hash.index.val - draws * hash.increment.val + tetrahedral draws [ZMOD 2 ^ 64] ∧
        after.increment.val ≡ hash.increment.val - triangular draws [ZMOD 2 ^ 64] ∧
        after.count.val ≡ draws + 1 [ZMOD 2 ^ 64] ⦄ := by
  induction draws with
  | zero =>
    simp [drawn, WP.spec_ok, tetrahedral, triangular, hCount]
  | succ draws ih =>
    unfold drawn
    apply WP.spec_bind ih
    rintro before ⟨hIndex, hIncrement, hBefore⟩
    apply WP.spec_mono (next_refines before)
    intro next hNext
    have hI : next.index.val = long (before.index.val - before.increment.val) :=
      congrArg Numbers.index hNext
    have hS : next.increment.val = long (before.increment.val - before.count.val) :=
      congrArg Numbers.increment hNext
    have hC : next.count.val = long (before.count.val + 1) := congrArg Numbers.count hNext
    refine ⟨?_, ?_, ?_⟩
    · rw [hI]
      refine (long_modEq _).trans ((hIndex.sub hIncrement).trans (modEq_of_eq ?_))
      simp only [tetrahedral]
      push_cast
      ring
    · rw [hS]
      refine (long_modEq _).trans ((hIncrement.sub hBefore).trans (modEq_of_eq ?_))
      simp only [triangular]
      ring
    · rw [hC]
      refine (long_modEq _).trans ((hBefore.add_right 1).trans (modEq_of_eq ?_))
      push_cast
      ring

/-- The id of the draw after `draws` others from two seeds. -/
def idAfter (index increment : I64) (draws : Nat) : Result I16 := do
  let hash ← EnhancedDoubleHash.new index increment
  let after ← drawn draws hash
  EnhancedDoubleHash.id after

/-- Every id is the low half word of `index - n * increment` with a tetrahedral number added, which is
the enhanced double hashing that Pekko names (`:71-73`, `:86-87`). -/
theorem id_is_enhanced_double_hash (index increment : I64) (draws : Nat) :
    idAfter index increment draws
      ⦃ id => id.val = short (index.val - draws * increment.val + tetrahedral draws) ⦄ := by
  unfold idAfter EnhancedDoubleHash.new
  simp only [bind_ok]
  apply WP.spec_bind (drawn_modEq draws _ (by simp))
  rintro after ⟨hIndex, -, -⟩
  apply WP.spec_mono (id_refines after)
  intro id hId
  rw [hId]
  exact short_of_modEq hIndex

end DnsIdGenerator.Proofs
