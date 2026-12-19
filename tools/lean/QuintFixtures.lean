-- SPDX-License-Identifier: Apache-2.0
import QuintFixtures.Funs

open Aeneas Aeneas.Std Result
namespace quint_fixtures_domain

theorem complete_state (previous : Bool) :
    state_source true previous = ok StateSource.Current := rfl

theorem repeat_only_after_state :
    state_source false true = ok StateSource.Previous ∧
    state_source false false = ok StateSource.Missing := ⟨rfl, rfl⟩

theorem aligned_iff (a s : Std.Usize) :
    aligned a s = ok true ↔ a ≠ 0#usize ∧ a = s := by
  by_cases h : a = 0#usize <;> simp [aligned, h]

theorem edit_iff (nonempty : Bool) (count : Std.Usize) :
    accept_edit nonempty count = ok true ↔ nonempty = true ∧ count = 1#usize := by
  cases nonempty <;> simp [accept_edit]

theorem key_iff (filtered exactKey prefixKey : Bool) :
    include_key filtered exactKey prefixKey = ok true ↔
      filtered = false ∨ exactKey = true ∨ prefixKey = true := by
  cases filtered <;> cases exactKey <;> cases prefixKey <;> simp [include_key]

theorem binding_iff (spec role generator : Bool) :
    bound spec role generator = ok true ↔ spec = true ∧ role = true ∧ generator = true := by
  cases spec <;> cases role <;> cases generator <;> simp [bound]

theorem shard_zero (p : Std.Usize) : shard p 0#usize = ok none := by
  simp [shard]

theorem shard_covers (p n : Std.Usize) (pos : 0 < n.val) :
    shard p n ⦃ out => ∃ k, out = some k ∧ k.val = p.val % n.val ∧ k.val < n.val ⦄ := by
  have nz : n ≠ 0#usize := by
    intro h
    subst n
    simp at pos
  unfold shard
  simp only [nz, ↓reduceIte]
  step as ⟨k, hk⟩
  try simp only [WP.spec_ok]
  exact ⟨k, rfl, hk, hk.symm ▸ Nat.mod_lt p.val pos⟩

theorem shard_disjoint (p n x y : Std.Usize)
    (hx : shard p n = ok (some x)) (hy : shard p n = ok (some y)) : x = y := by
  rw [hx] at hy
  simpa using hy

theorem empty_request (failed : Bool) : status 0#usize failed = ok 2#u8 := by
  simp [status]

theorem empty_shard (total : Std.Usize) (h : total ≠ 0#usize) :
    status total (([] : List Bool).any id) = ok 0#u8 := by
  simp [status, h]

theorem difference_fails (total : Std.Usize) (h : total ≠ 0#usize) :
    status total true = ok 1#u8 := by
  simp [status, h]

end quint_fixtures_domain
