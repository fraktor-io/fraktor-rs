import HeavyQueueGuard
import QuintShards.Funs
import QuintShards.Spec

/-
tools/quint-shards-domain/specs/quint_shards.qnt (#2620). The refinements show that the
Rust functions compute the Quint operators; the other theorems are the spec's invariants
about them.

| Theorem | Quint |
|---|---|
| `checks_all_refines` | `checksAll` |
| `agrees_refines` | `agrees` |
| `empty_shards_refines` | `emptyShards` |
| `agrees_only_when_same` | `acceptsOnlyThePublishedPlan` |
| `empty_holds_no_selected` | `leftOutHoldsNothingRequired` |
| `all_selected_leaves_none_out`, `empty_exactly` | `emptyShards` |

The split is the registered-weight LPT split, which the Rust takes as given, so
`plansTheSplit` has no function to prove here. It and `checkedAtMostOnce`,
`passMeansChecked` and `rejectionFails` are about the order of the detector, the seven
shard jobs and the gate; the spec and its MBT replay check them.
-/
namespace QuintShards.Proofs

open Aeneas Aeneas.Std Result quint_shards_domain

/-- The shard numbers of a split as the Quint integers. -/
def nats (split : List U8) : List Nat := split.map (·.val)

/-! ## Refinements -/

theorem checks_all_refines (facts : domain.change_facts.ChangeFacts) :
    domain.change_facts.ChangeFacts.checks_all facts = ok (Spec.checksAll facts.registry facts.workflow) := by
  cases facts with
  | mk registry workflow =>
    cases registry <;> simp [domain.change_facts.ChangeFacts.checks_all, Spec.checksAll]

theorem same_from_loop_spec (planned mine : Slice U8) (hlen : planned.length = mine.length) :
    ∀ (n : Nat) (i : Usize) (same : Bool), planned.length - i.val = n →
      domain.shard_plan.same_from_loop planned mine i same ⦃ r =>
        (r = true ↔ same = true ∧ ∀ j, i.val ≤ j → (h : j < planned.length) →
          planned.val[j] = mine.val[j]'(by scalar_tac)) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro i same hn
    rw [domain.shard_plan.same_from_loop]
    have hnot : ¬ (i < Slice.len planned) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok]
    constructor
    · intro h; exact ⟨h, fun j hj hlt => by scalar_tac⟩
    · intro h; exact h.1
  | succ k ih =>
    intro i same hn
    rw [domain.shard_plan.same_from_loop]
    have hlt : i < Slice.len planned := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ x, hx ⟩
    step as ⟨ y, hy ⟩
    have hj : i.val < mine.length := by scalar_tac
    by_cases hne : x = y
    · have hb : (x != y) = false := by simp [hne]
      simp only [hb, Bool.false_eq_true, ↓reduceIte]
      step as ⟨ i1, hi1 ⟩
      refine WP.spec_mono (ih i1 same (by scalar_tac)) ?_
      intro r hr
      rw [hr]
      constructor
      · rintro ⟨hs, hrest⟩
        refine ⟨hs, fun j hji hjl => ?_⟩
        rcases Nat.lt_or_ge i.val j with hgt | hle
        · exact hrest j (by scalar_tac) hjl
        · have hji' : j = i.val := Nat.le_antisymm hle hji
          subst hji'
          rw [← hx, ← hy, hne]
      · rintro ⟨hs, hall⟩
        exact ⟨hs, fun j hji hjl => hall j (by scalar_tac) hjl⟩
    · have hb : (x != y) = true := by simp [hne]
      simp only [hb, ↓reduceIte]
      step as ⟨ i1, hi1 ⟩
      refine WP.spec_mono (ih i1 false (by scalar_tac)) ?_
      intro r hr
      rw [hr]
      simp only [Bool.false_eq_true, false_and, false_iff, not_and, not_forall]
      intro _
      exact ⟨i.val, le_refl _, by scalar_tac, by rw [← hx, ← hy]; exact hne⟩

theorem nats_inj {a b : List U8} : nats a = nats b ↔ a = b := by
  constructor
  · intro h
    apply List.map_injective_iff.mpr _ h
    intro x y hxy
    exact UScalar.eq_of_val_eq hxy
  · intro h; rw [h]

theorem agrees_refines (plannedEvery : Bool) (planned : Slice U8) (mineEvery : Bool) (mine : Slice U8) :
    domain.shard_plan.agrees plannedEvery planned mineEvery mine ⦃ same =>
      (same = true ↔ Spec.agrees plannedEvery (nats planned.val) mineEvery (nats mine.val)) ⦄ := by
  unfold domain.shard_plan.agrees Spec.agrees
  rw [nats_inj]
  split
  · rename_i hevery
    dsimp only
    split
    · rename_i hlen
      have hl : planned.length = mine.length := by scalar_tac
      unfold domain.shard_plan.same_from
      refine WP.spec_mono (same_from_loop_spec planned mine hl _ 0#usize true rfl) ?_
      intro r hr
      rw [hr]
      constructor
      · rintro ⟨-, hall⟩
        refine ⟨hevery, ?_⟩
        apply List.ext_getElem (by simpa using hl)
        intro j h1 h2
        exact hall j (by simp) h1
      · rintro ⟨-, heq⟩
        refine ⟨rfl, fun j _ hj => ?_⟩
        exact List.getElem_of_eq heq hj
    · rename_i hlen
      simp only [WP.spec_ok, Bool.false_eq_true, false_iff, not_and]
      intro _ heq
      apply hlen
      apply UScalar.eq_of_val_eq
      simp [heq]
  · rename_i hevery
    simp [hevery]

theorem mark_spec (used : Array Bool 7#usize) (shard : U8) :
    domain.empty_shards.mark used shard ⦃ marked =>
      ∀ s < 7, marked.val[s]! = (used.val[s]! || shard.val == s) ⦄ := by
  unfold domain.empty_shards.mark
  split
  · rename_i hlt
    step as ⟨ i, hi ⟩
    step as ⟨ marked, hmarked ⟩
    rename_i s hs
    rw [hmarked]
    have hiv : i.val = shard.val := by scalar_tac
    have hb : i.val < used.val.length := by simp; scalar_tac
    by_cases h : shard.val = s
    · subst h
      simp [List.getElem!_eq_getElem?_getD, ← hiv, List.getElem?_set_self hb]
    · have hne : i.val ≠ s := by rw [hiv]; exact h
      simp [List.getElem!_eq_getElem?_getD, List.getElem?_set_ne hne, h]
  · rename_i hge
    simp only [WP.spec_ok]
    intro s hs
    have : shard.val ≠ s := by scalar_tac
    simp [this]

theorem holds_step (shards : List U8) (selected : List Bool) (i s : Nat)
    (hi : i < shards.length) (hi' : i < selected.length) :
    Spec.holdsSelected (nats (shards.drop i)) (selected.drop i) s =
      ((selected[i] && shards[i].val == s) ||
        Spec.holdsSelected (nats (shards.drop (i + 1))) (selected.drop (i + 1)) s) := by
  have hnats : nats (shards.drop i) = shards[i].val :: nats (shards.drop (i + 1)) := by
    rw [List.drop_eq_getElem_cons hi]; rfl
  rw [hnats, List.drop_eq_getElem_cons hi']
  simp only [Spec.holdsSelected, List.zip_cons_cons, List.any_cons]

theorem all_step (selected : List Bool) (i : Nat) (hi : i < selected.length) :
    (selected.drop i).all id = (selected[i] && (selected.drop (i + 1)).all id) := by
  rw [List.drop_eq_getElem_cons hi, List.all_cons]
  rfl

theorem empty_shards_loop_spec (shards : Slice U8) (selected : Slice Bool)
    (hlen : selected.length = shards.length) :
    ∀ (n : Nat) (used : Array Bool 7#usize) (every : Bool) (i : Usize),
      shards.length - i.val = n → i.val ≤ shards.length →
      domain.empty_shards.empty_shards_loop shards selected used every i ⦃ r =>
        (∀ s < 7, r.1.val[s]! =
          (used.val[s]! || Spec.holdsSelected (nats (shards.val.drop i.val)) (selected.val.drop i.val) s)) ∧
        r.2 = (every && (selected.val.drop i.val).all id) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro used every i hn hle
    rw [domain.empty_shards.empty_shards_loop]
    have hnot : ¬ (i < Slice.len shards) := by scalar_tac
    have hdrop : shards.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    have hdrop' : selected.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [hnot, hdrop, hdrop', nats, Spec.holdsSelected]
  | succ k ih =>
    intro used every i hn hle
    rw [domain.empty_shards.empty_shards_loop]
    have hlt : i < Slice.len shards := by scalar_tac
    have hi : i.val < shards.length := by scalar_tac
    have hi' : i.val < selected.length := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ b, hb ⟩
    subst hb
    have hk : k = shards.length - (i.val + 1) := by scalar_tac
    have hle1 : i.val + 1 ≤ shards.length := by scalar_tac
    cases hsel : selected.val[i.val]
    · simp only [Bool.false_eq_true, ↓reduceIte]
      step as ⟨ i2, hi2 ⟩
      refine WP.spec_mono (ih used false i2 (by rw [hi2, hk]) (by rw [hi2]; exact hle1)) ?_
      rintro ⟨r1, r2⟩ ⟨hr1, hr2⟩
      refine ⟨fun s hs => ?_, ?_⟩
      · rw [hr1 s hs, holds_step shards.val selected.val i.val s hi hi', hi2, hsel]
        simp
      · rw [hr2, all_step selected.val i.val hi', hi2, hsel]
        simp
    · simp only [↓reduceIte]
      step as ⟨ x, hx ⟩
      step with mark_spec as ⟨ used2, hused2 ⟩
      step as ⟨ i2, hi2 ⟩
      refine WP.spec_mono (ih used2 every i2 (by rw [hi2, hk]) (by rw [hi2]; exact hle1)) ?_
      rintro ⟨r1, r2⟩ ⟨hr1, hr2⟩
      refine ⟨fun s hs => ?_, ?_⟩
      · rw [hr1 s hs, hused2 s hs, holds_step shards.val selected.val i.val s hi hi', hi2, ← hx, hsel]
        cases used.val[s]! <;> simp
      · rw [hr2, all_step selected.val i.val hi', hi2, hsel]
        simp

theorem empty_shards_refines (shards : Slice U8) (selected : Slice Bool)
    (hlen : selected.length = shards.length) :
    domain.empty_shards.empty_shards shards selected ⦃ mask =>
      mask.val = Spec.emptyShards (nats shards.val) selected.val ⦄ := by
  unfold domain.empty_shards.empty_shards
  step with empty_shards_loop_spec shards selected hlen _ _ true 0#usize rfl (Nat.zero_le _) as
    ⟨ used1, every, hused, hevery ⟩
  simp only [Array.repeat_val, Bool.true_and] at hused hevery
  have h0 := hused 0 (by decide)
  have h1 := hused 1 (by decide)
  have h2 := hused 2 (by decide)
  have h3 := hused 3 (by decide)
  have h4 := hused 4 (by decide)
  have h5 := hused 5 (by decide)
  have h6 := hused 6 (by decide)
  simp at h0 h1 h2 h3 h4 h5 h6 hevery
  split
  · rename_i hall
    have hsel : selected.val.all id = true := by rw [hall] at hevery; simpa using hevery.symm
    simp [Spec.emptyShards, hsel]
  · rename_i hall
    step as ⟨ b0, hb0 ⟩
    step as ⟨ b1, hb1 ⟩
    step as ⟨ b2, hb2 ⟩
    step as ⟨ b3, hb3 ⟩
    step as ⟨ b4, hb4 ⟩
    step as ⟨ b5, hb5 ⟩
    step as ⟨ b6, hb6 ⟩
    have hnot : (selected.val.all id) = false := by rw [← hevery]; simpa using hall
    simp only [Spec.emptyShards, hnot, Bool.false_eq_true, ↓reduceIte, Array.make_val]
    simp [List.range_succ, hb0, hb1, hb2, hb3, hb4, hb5, hb6, ← h0, ← h1, ← h2, ← h3, ← h4, ← h5, ← h6]

/-! ## The invariants of quint_shards.qnt -/

/-- `acceptsOnlyThePublishedPlan`: a job goes on only with the plan it recomputed. -/
theorem agrees_only_when_same (plannedEvery : Bool) (planned : Slice U8) (mineEvery : Bool) (mine : Slice U8) :
    domain.shard_plan.agrees plannedEvery planned mineEvery mine ⦃ same =>
      same = true → plannedEvery = mineEvery ∧ planned.val = mine.val ⦄ := by
  refine WP.spec_mono (agrees_refines plannedEvery planned mineEvery mine) ?_
  intro same hsame hok
  obtain ⟨hevery, hsplit⟩ := hsame.mp hok
  exact ⟨hevery, nats_inj.mp hsplit⟩

/-- `leftOutHoldsNothingRequired`: a shard left out holds no selected spec. -/
theorem empty_holds_no_selected (split : List Nat) (selected : List Bool) (s : Nat)
    (hempty : (Spec.emptyShards split selected)[s]? = some true) :
    ∀ entry ∈ List.zip split selected, entry.2 = true → entry.1 ≠ s := by
  unfold Spec.emptyShards at hempty
  split at hempty
  · rcases s with _ | _ | _ | _ | _ | _ | _ | s <;> simp at hempty
  · simp only [List.getElem?_map] at hempty
    by_cases hs : s < 7
    · rw [List.getElem?_range hs] at hempty
      simp only [Option.map_some, Option.some.injEq, Bool.not_eq_eq_eq_not, Bool.not_true] at hempty
      simp only [Spec.holdsSelected, List.any_eq_false, Bool.and_eq_true, beq_iff_eq, not_and] at hempty
      intro entry hentry hsel heq
      exact hempty entry hentry hsel heq
    · rw [List.getElem?_eq_none (by simpa using Nat.le_of_not_lt hs)] at hempty
      simp at hempty

/-- Every shard runs when every spec is selected. -/
theorem all_selected_leaves_none_out (split : List Nat) (selected : List Bool) (hall : selected.all id = true) :
    Spec.emptyShards split selected = [false, false, false, false, false, false, false] := by
  simp [Spec.emptyShards, hall]

/-- Otherwise exactly the shards without a selected spec are left out. -/
theorem empty_exactly (split : List Nat) (selected : List Bool) (hsome : selected.all id = false) (s : Nat)
    (hs : s < 7) :
    (Spec.emptyShards split selected)[s]? = some (!Spec.holdsSelected split selected s) := by
  simp [Spec.emptyShards, hsome, hs]

end QuintShards.Proofs
