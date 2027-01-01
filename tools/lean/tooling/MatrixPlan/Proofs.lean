-- SPDX-License-Identifier: Apache-2.0
import MatrixPlan.Funs
import MatrixPlan.Spec

/-!
`tools/xtask/check-domain/src/matrix_plan.rs` computes the plan of `MatrixPlan.Spec`. Each function
returns `ok` on every input: capped sums, a budget of 0, no item, and any earlier shard numbers.
-/
namespace MatrixPlan.Proofs

open Aeneas Aeneas.Std Result check_domain check_domain.matrix_plan MatrixPlan.Spec

/-! ## The sizes -/

theorem number_spec (size : MatrixSize) : MatrixSize.number size ⦃ n => n.val = num size ⦄ := by
  cases size <;> simp [MatrixSize.number, num]

/-- Every size is a power of two from 1 to 16. -/
theorem size_is_power_of_two (size : MatrixSize) : ∃ e ≤ 4, num size = 2 ^ e := by
  cases size
  · exact ⟨0, by decide, rfl⟩
  · exact ⟨1, by decide, rfl⟩
  · exact ⟨2, by decide, rfl⟩
  · exact ⟨3, by decide, rfl⟩
  · exact ⟨4, by decide, rfl⟩

theorem num_injective (a b : MatrixSize) (h : num a = num b) : a = b := by
  cases a <;> cases b <;> simp_all [num]

/-- Over all of `u32`: a number is the number of a size and gives it, or it is refused. -/
theorem of_cases (n : U32) :
    (∃ size, n.val = num size ∧ MatrixSize.of n = ok (some size)) ∨
      ((∀ size, n.val ≠ num size) ∧ MatrixSize.of n = ok none) := by
  unfold MatrixSize.of
  split
  · exact .inl ⟨.One, rfl, rfl⟩
  · exact .inl ⟨.Two, rfl, rfl⟩
  · exact .inl ⟨.Four, rfl, rfl⟩
  · exact .inl ⟨.Eight, rfl, rfl⟩
  · exact .inl ⟨.Sixteen, rfl, rfl⟩
  · rename_i one two four eight sixteen
    refine .inr ⟨fun size same => ?_, rfl⟩
    cases size
    · exact one (UScalar.eq_of_val_eq same)
    · exact two (UScalar.eq_of_val_eq same)
    · exact four (UScalar.eq_of_val_eq same)
    · exact eight (UScalar.eq_of_val_eq same)
    · exact sixteen (UScalar.eq_of_val_eq same)

theorem of_iff (n : U32) (size : MatrixSize) :
    MatrixSize.of n = ok (some size) ↔ n.val = num size := by
  rcases of_cases n with ⟨own, value, reads⟩ | ⟨other, reads⟩
  · rw [reads, value]
    constructor
    · intro same
      simp only [ok.injEq, Option.some.injEq] at same
      rw [same]
    · intro same
      rw [num_injective own size same]
  · rw [reads]
    constructor
    · intro same
      simp at same
    · intro same
      exact absurd same (other size)

theorem of_refused_iff (n : U32) : MatrixSize.of n = ok none ↔ ∀ size, n.val ≠ num size := by
  rcases of_cases n with ⟨own, value, reads⟩ | ⟨other, reads⟩
  · rw [reads]
    exact ⟨fun h => by simp at h, fun h => absurd value (h own)⟩
  · rw [reads]
    exact ⟨fun _ => other, fun _ => rfl⟩

theorem at_least_spec (n : U64) :
    MatrixSize.at_least n ⦃ r => (n.val ≤ num r ∨ num r = 16) ∧ ∀ s, n.val ≤ num s → num r ≤ num s ⦄ := by
  unfold MatrixSize.at_least
  split_ifs <;> simp only [WP.spec_ok] <;> refine ⟨by simp only [num]; scalar_tac, ?_⟩ <;>
    intro s hs <;> cases s <;> simp only [num] at * <;> scalar_tac

theorem at_most_spec (n : U64) :
    MatrixSize.at_most n ⦃ r => num r ≤ max n.val 1 ∧ ∀ s, num s ≤ n.val → num s ≤ num r ⦄ := by
  unfold MatrixSize.at_most
  split_ifs <;> simp only [WP.spec_ok] <;> refine ⟨by simp only [num]; scalar_tac, ?_⟩ <;>
    intro s hs <;> cases s <;> simp only [num] at * <;> scalar_tac

/-! ## The weights -/

theorem max_val : (core.num.U64.MAX).val = 2 ^ 64 - 1 := by simp [core.num.U64.MAX]; decide

theorem add_capped_spec (a b : U64) : add_capped a b ⦃ r => r.val = capAdd a.val b.val ⦄ := by
  unfold add_capped capAdd
  have hmax := max_val
  step as ⟨ i, hi ⟩
  split
  · simp only [WP.spec_ok]
    scalar_tac
  · step as ⟨ s, hs ⟩
    scalar_tac

theorem ceil_div_spec (n d : U64) : ceil_div n d ⦃ r => r.val = ceilDiv n.val d.val ⦄ := by
  unfold ceil_div
  by_cases hn : n = 0#u64
  · simp [hn, ceilDiv]
  · have hn' : n.val ≠ 0 := by scalar_tac
    by_cases hd : d ≤ 1#u64
    · simp only [hn, hd, ↓reduceIte, WP.spec_ok, ceilDiv, hn']
      split
      · rfl
      · have one : d.val = 1 := by scalar_tac
        rw [one, Nat.div_one]
        scalar_tac
    · have hd' : d.val ≠ 0 := by scalar_tac
      simp only [hn, hd, ↓reduceIte]
      step as ⟨ m, hm ⟩
      have hm' : m.val = n.val - 1 := by scalar_tac
      step as ⟨ q, hq ⟩
      have hqm : q.val ≤ m.val := by rw [hq]; exact Nat.div_le_self _ _
      step as ⟨ r, hr ⟩
      rw [ceilDiv, ite_eq_right hn', ite_eq_right hd', hr, hq, hm']

theorem seconds_spec (work : U128) :
    seconds work ⦃ r => r.val = min (ceilDiv work.val 100) (2 ^ 64 - 1) ⦄ := by
  have hmax := max_val
  have hcast : (UScalar.cast .U128 core.num.U64.MAX).val = 2 ^ 64 - 1 := by
    rw [UScalar.cast_val_eq, hmax]; decide
  have tail (whole : U128) (h : whole.val = ceilDiv work.val 100) :
      (do
        let i ← lift (UScalar.cast .U128 core.num.U64.MAX)
        if whole > i then ok core.num.U64.MAX else ok (UScalar.cast .U64 whole))
        ⦃ r => r.val = min (ceilDiv work.val 100) (2 ^ 64 - 1) ⦄ := by
    simp only [lift, bind_ok]
    split
    · rename_i hgt
      have hgt' : 2 ^ 64 - 1 < whole.val := by rw [← hcast]; scalar_tac
      simp only [WP.spec_ok, hmax]
      rw [← h, Nat.min_eq_right (Nat.le_of_lt hgt')]
    · rename_i hle
      have hle' : whole.val ≤ 2 ^ 64 - 1 := by rw [← hcast]; scalar_tac
      simp only [WP.spec_ok]
      rw [← h, Nat.min_eq_left hle', UScalar.cast_val_eq]
      exact Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt hle' (by decide))
  unfold seconds
  by_cases hz : work = 0#u128
  · simp only [hz, ↓reduceIte, bind_ok]
    have := tail 0#u128 (by simp [hz, ceilDiv])
    simpa [hz] using this
  · have hz' : work.val ≠ 0 := by scalar_tac
    simp only [hz, ↓reduceIte]
    step as ⟨ m, hm ⟩
    step as ⟨ q, hq ⟩
    have hqm : q.val ≤ m.val := by rw [hq]; exact Nat.div_le_self _ _
    step as ⟨ whole, hwhole ⟩
    refine tail whole ?_
    have hm' : m.val = work.val - 1 := by scalar_tac
    rw [hwhole, hq, hm', ceilDiv, ite_eq_right hz', ite_eq_right (by decide)]

theorem index_ok (items : Slice Item) (i : Usize) (h : i.val < items.val.length) :
    Slice.index_usize items i = ok (items.val[i.val]'h) := by
  simp [Slice.index_usize, h]

theorem total_loop_spec (items : Slice Item) :
    ∀ (k : Nat) (acc : U64) (i : Usize), i.val + k = items.val.length →
      total_loop items acc i ⦃ r => r.val =
        (items.val.drop i.val).foldl (fun sum x => capAdd sum x.weight.val) acc.val ⦄ := by
  intro k
  induction k with
  | zero =>
    intro acc i hi
    rw [total_loop]
    have hnot : ¬ (i < Slice.len items) := by scalar_tac
    have hdrop : items.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [hnot, hdrop]
  | succ k ih =>
    intro acc i hi
    rw [total_loop]
    have hlt : i < Slice.len items := by scalar_tac
    have hlt_nat : i.val < items.val.length := by scalar_tac
    simp only [hlt, ↓reduceIte, index_ok items i hlt_nat, bind_ok]
    step with add_capped_spec as ⟨ t, ht ⟩
    step as ⟨ i1, hi1 ⟩
    have hi1' : i1.val = i.val + 1 := by scalar_tac
    refine WP.spec_mono (ih t i1 (by scalar_tac)) ?_
    intro r hr
    simp only [hr, hi1', ht, List.drop_eq_getElem_cons hlt_nat, List.foldl_cons]

theorem total_spec (items : Slice Item) : total items ⦃ r => r.val = totalOf items.val ⦄ := by
  refine WP.spec_mono (total_loop_spec items items.val.length 0#u64 0#usize (by simp)) ?_
  intro r hr
  simpa [totalOf] using hr

theorem heaviest_loop_spec (items : Slice Item) :
    ∀ (k : Nat) (acc : U64) (i : Usize), i.val + k = items.val.length →
      heaviest_loop items acc i ⦃ r => r.val =
        (items.val.drop i.val).foldl (fun m x => max m x.weight.val) acc.val ⦄ := by
  intro k
  induction k with
  | zero =>
    intro acc i hi
    rw [heaviest_loop]
    have hnot : ¬ (i < Slice.len items) := by scalar_tac
    have hdrop : items.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [hnot, hdrop]
  | succ k ih =>
    intro acc i hi
    rw [heaviest_loop]
    have hlt : i < Slice.len items := by scalar_tac
    have hlt_nat : i.val < items.val.length := by scalar_tac
    simp only [hlt, ↓reduceIte, index_ok items i hlt_nat, bind_ok]
    by_cases hgt : (items.val[i.val]'hlt_nat).weight > acc
    · simp only [hgt, ↓reduceIte, bind_ok]
      step as ⟨ i1, hi1 ⟩
      have hi1' : i1.val = i.val + 1 := by scalar_tac
      refine WP.spec_mono (ih _ i1 (by scalar_tac)) ?_
      intro r hr
      have hmx : max acc.val (items.val[i.val]'hlt_nat).weight.val
          = (items.val[i.val]'hlt_nat).weight.val := by scalar_tac
      simp only [hr, hi1', List.drop_eq_getElem_cons hlt_nat, List.foldl_cons, hmx]
    · simp only [hgt, ↓reduceIte, bind_ok]
      step as ⟨ i1, hi1 ⟩
      have hi1' : i1.val = i.val + 1 := by scalar_tac
      refine WP.spec_mono (ih _ i1 (by scalar_tac)) ?_
      intro r hr
      have hmx : max acc.val (items.val[i.val]'hlt_nat).weight.val = acc.val := by scalar_tac
      simp only [hr, hi1', List.drop_eq_getElem_cons hlt_nat, List.foldl_cons, hmx]

theorem heaviest_spec (items : Slice Item) :
    heaviest items ⦃ r => r.val = heaviestOf items.val ⦄ := by
  refine WP.spec_mono (heaviest_loop_spec items items.val.length 0#u64 0#usize (by simp)) ?_
  intro r hr
  simpa [heaviestOf] using hr

theorem needed_spec (items : Slice Item) (budget : U64) :
    needed items budget ⦃ r => r.val = neededOf items.val budget.val ⦄ := by
  unfold needed
  step with heaviest_spec as ⟨ m, hm ⟩
  by_cases h : m > budget
  · simp only [h, ↓reduceIte, bind_ok]
    step with total_spec as ⟨ t, ht ⟩
    refine WP.spec_mono (ceil_div_spec t m) ?_
    intro r hr
    have hmax : max (heaviestOf items.val) budget.val = m.val := by rw [← hm]; scalar_tac
    rw [hr, neededOf, hmax, ht]
  · simp only [h, ↓reduceIte, bind_ok]
    step with total_spec as ⟨ t, ht ⟩
    refine WP.spec_mono (ceil_div_spec t budget) ?_
    intro r hr
    have hmax : max (heaviestOf items.val) budget.val = budget.val := by rw [← hm]; scalar_tac
    rw [hr, neededOf, hmax, ht]

/-! ## The number of shards -/

/-- `automaticIsLeast`: the smallest size with the needed shards, clamped to 8. -/
theorem automatic_spec (items : Slice Item) (budget : U64) :
    automatic items budget ⦃ r => Automatic items.val budget.val r ⦄ := by
  unfold automatic
  step with needed_spec as ⟨ n, hn ⟩
  step with at_least_spec as ⟨ wanted, hreach, hleast ⟩
  have hdiv : (RUNNERS / READY : Result U32) = ok 9#u32 := by simp only [RUNNERS, READY]; rfl
  simp only [hdiv, bind_ok, lift]
  step with at_most_spec as ⟨ most, hle, hgreatest ⟩
  have hcast : (UScalar.cast .U64 9#u32).val = 9 := by rfl
  rw [hcast] at hle hgreatest
  have hmost : num most = 8 := by
    have h8 := hgreatest .Eight (by decide)
    cases most <;> simp [num] at hle h8 ⊢
  step with number_spec as ⟨ a, ha ⟩
  step with number_spec as ⟨ b, hb ⟩
  rw [hn] at hreach hleast
  split
  · rename_i hab
    have hab' : num wanted ≤ 8 := by rw [← ha, ← hmost, ← hb]; scalar_tac
    simp only [WP.spec_ok]
    refine ⟨hab', ?_, hleast⟩
    rcases hreach with h | h
    · exact Or.inl h
    · rw [h] at hab'; exact absurd hab' (by decide)
  · rename_i hab
    have hab' : 8 < num wanted := by rw [← ha, ← hmost, ← hb]; scalar_tac
    simp only [WP.spec_ok]
    refine ⟨Nat.le_of_eq hmost, Or.inr hmost, ?_⟩
    intro s hs
    rw [hmost]
    exact Nat.le_of_lt (Nat.lt_of_lt_of_le hab' (hleast s hs))

/-- A plan is `Automatic` for one size at most. -/
theorem automatic_unique (items : List Item) (budget : Nat) (a b : MatrixSize)
    (ha : Automatic items budget a) (hb : Automatic items budget b) : a = b := by
  obtain ⟨ha8, har, hal⟩ := ha
  obtain ⟨hb8, hbr, hbl⟩ := hb
  refine num_injective a b (Nat.le_antisymm ?_ ?_)
  · rcases hbr with h | h
    · exact hal b h
    · rw [h]; exact ha8
  · rcases har with h | h
    · exact hbl a h
    · rw [h]; exact hb8

/-- `automaticLeavesRunners`: the Ready pull requests fit into the pool with this matrix, and with
the next size after 8 they do not. -/
theorem automatic_leaves_runners (items : List Item) (budget : Nat) (size : MatrixSize)
    (h : Automatic items budget size) :
    READY.val * num size ≤ RUNNERS.val ∧ RUNNERS.val < READY.val * num .Sixteen := by
  simp only [RUNNERS, READY]
  exact ⟨Nat.le_trans (Nat.mul_le_mul_left 4 h.1) (by decide), by decide⟩

/-- Without work one shard is enough. -/
theorem no_work_one_shard (items : List Item) (budget : Nat) (size : MatrixSize)
    (h : Automatic items budget size) (hzero : totalOf items = 0) : size = .One := by
  have hn : neededOf items budget = 0 := by simp [neededOf, ceilDiv, hzero]
  have h1 := h.2.2 .One (by rw [hn]; exact Nat.zero_le _)
  cases size <;> simp [num] at h1 ⊢

theorem no_item_one_shard (budget : Nat) (size : MatrixSize) (h : Automatic [] budget size) :
    size = .One :=
  no_work_one_shard [] budget size h rfl

/-- Half of an automatic size does not reach the needed shards. -/
theorem half_is_too_small (items : List Item) (budget : Nat) (size half : MatrixSize)
    (h : Automatic items budget size) (hh : num size = 2 * num half) :
    num half < neededOf items budget := by
  refine Nat.lt_of_not_le fun hle => ?_
  have hs := h.2.2 half hle
  rw [hh] at hs
  cases half <;> simp [num] at hs

theorem ceilDiv_le_iff (t d m : Nat) (hd : 0 < d) : ceilDiv t d ≤ m ↔ t ≤ m * d := by
  unfold ceilDiv
  by_cases ht : t = 0
  · simp [ht]
  · have hd' : d ≠ 0 := Nat.ne_of_gt hd
    rw [ite_eq_right ht, ite_eq_right hd', Nat.add_one_le_iff, Nat.div_lt_iff_lt_mul hd]
    generalize m * d = p
    constructor <;> intro h <;> scalar_tac

/-! ## The weight of a part -/

/-- The value of a weight, with its cap. -/
theorem weight_value (cost : Cost) (tests : U64) :
    weight cost tests ⦃ r => r.val = min (cost.base.val +
      max (ceilDiv (tests.val * cost.test.val) 100) cost.longest.val) (2 ^ 64 - 1) ⦄ := by
  have ht : (UScalar.cast .U128 tests).val = tests.val := by
    rw [UScalar.cast_val_eq]
    exact Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (show tests.val ≤ 2 ^ 64 - 1 by scalar_tac) (by decide))
  have hc : (UScalar.cast .U128 cost.test).val = cost.test.val := by
    rw [UScalar.cast_val_eq]
    exact Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (show cost.test.val ≤ 2 ^ 64 - 1 by scalar_tac) (by decide))
  have hfit : (UScalar.cast .U128 tests).val * (UScalar.cast .U128 cost.test).val ≤ U128.max := by
    rw [ht, hc]
    have h := Nat.mul_le_mul (show tests.val ≤ 2 ^ 64 - 1 by scalar_tac)
      (show cost.test.val ≤ 2 ^ 64 - 1 by scalar_tac)
    exact Nat.le_trans h (by scalar_tac)
  have hlongest : cost.longest.val ≤ 2 ^ 64 - 1 := by scalar_tac
  unfold weight
  simp only [lift, bind_ok]
  step as ⟨ work, hwork ⟩
  step with seconds_spec as ⟨ pool, hpool ⟩
  rw [hwork, ht, hc] at hpool
  generalize ceilDiv (tests.val * cost.test.val) 100 = needed at hpool ⊢
  split <;> simp only [bind_ok]
  · refine WP.spec_mono (add_capped_spec cost.base pool) ?_
    intro r hr
    rw [hr, capAdd]
    scalar_tac
  · refine WP.spec_mono (add_capped_spec cost.base cost.longest) ?_
    intro r hr
    rw [hr, capAdd]
    scalar_tac

/-- `contractHolds` of `part_weight_boundary.qnt`, over every cost and every number of tests. A
weight is the fewest seconds within which the part can end, or the largest `u64` when it needs more
than that. -/
theorem weight_is_the_least_time (cost : Cost) (tests : U64) :
    weight cost tests ⦃ r => (EndsWithin cost tests r.val ∨ r.val = 2 ^ 64 - 1) ∧
      ∀ s, EndsWithin cost tests s → r.val ≤ s ⦄ := by
  refine WP.spec_mono (weight_value cost tests) ?_
  intro r hr
  unfold EndsWithin
  generalize tests.val * cost.test.val = work at hr ⊢
  have hpool (m : Nat) := ceilDiv_le_iff work 100 m (by decide)
  generalize ceilDiv work 100 = pool at hr hpool
  refine ⟨?_, ?_⟩
  · have h := (hpool pool).mp (Nat.le_refl _)
    by_cases hcap : cost.base.val + max pool cost.longest.val ≤ 2 ^ 64 - 1
    · rw [Nat.min_eq_left hcap] at hr
      exact .inl ⟨by scalar_tac, by scalar_tac⟩
    · exact .inr (by rw [hr, Nat.min_eq_right (by scalar_tac)])
  · intro s ⟨hl, hw⟩
    have h := (hpool (s - cost.base.val)).mpr (by scalar_tac)
    rw [hr]
    exact Nat.le_trans (Nat.min_le_left _ _) (by scalar_tac)

/-! ## The work below the limit -/

/-- Below 8 the total fits: spread evenly, no shard has more than the budget or the heaviest item. -/
theorem below_the_limit_the_work_fits (items : List Item) (budget : Nat) (size : MatrixSize)
    (h : Automatic items budget size) (hlt : num size ≠ 8) (hb : 0 < budget) :
    totalOf items ≤ num size * max (heaviestOf items) budget := by
  rcases h.2.1 with hn | hn
  · exact (ceilDiv_le_iff _ _ _ (Nat.lt_of_lt_of_le hb (Nat.le_max_right _ _))).mp hn
  · exact absurd hn hlt

/-- An unset variable gives the automatic size; a set one gives its own size and is not clamped. -/
theorem size_automatic (items : Slice Item) (budget : U64) :
    size .Automatic items budget ⦃ r => ∃ s, r = some s ∧ Automatic items.val budget.val s ⦄ := by
  unfold size
  step with automatic_spec as ⟨ s, hs ⟩
  exact ⟨s, rfl, hs⟩

theorem size_set (n : U32) (items : Slice Item) (budget : U64) :
    size (.Shards n) items budget = MatrixSize.of n := rfl

/-! ## The shard of each item -/

theorem load_loop_spec (items : Slice Item) (shard : U32) :
    ∀ (k : Nat) (acc : U64) (i : Usize), i.val + k = items.val.length →
      load_loop items shard acc i ⦃ r => r.val = (items.val.drop i.val).foldl
        (fun sum x => if x.shard.val = shard.val then capAdd sum x.weight.val else sum) acc.val ⦄ := by
  intro k
  induction k with
  | zero =>
    intro acc i hi
    rw [load_loop]
    have hnot : ¬ (i < Slice.len items) := by scalar_tac
    have hdrop : items.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [hnot, hdrop]
  | succ k ih =>
    intro acc i hi
    rw [load_loop]
    have hlt : i < Slice.len items := by scalar_tac
    have hlt_nat : i.val < items.val.length := by scalar_tac
    simp only [hlt, ↓reduceIte, index_ok items i hlt_nat, bind_ok]
    by_cases hs : (items.val[i.val]'hlt_nat).shard = shard
    · have hs' : (items.val[i.val]'hlt_nat).shard.val = shard.val := by rw [hs]
      simp only [hs, ↓reduceIte]
      step with add_capped_spec as ⟨ t, ht ⟩
      step as ⟨ i1, hi1 ⟩
      have hi1' : i1.val = i.val + 1 := by scalar_tac
      refine WP.spec_mono (ih t i1 (by scalar_tac)) ?_
      intro r hr
      simp only [hr, hi1', ht, List.drop_eq_getElem_cons hlt_nat, List.foldl_cons, hs', ↓reduceIte]
    · have hs' : ¬ (items.val[i.val]'hlt_nat).shard.val = shard.val := by scalar_tac
      simp only [hs, ↓reduceIte, bind_ok]
      step as ⟨ i1, hi1 ⟩
      have hi1' : i1.val = i.val + 1 := by scalar_tac
      refine WP.spec_mono (ih acc i1 (by scalar_tac)) ?_
      intro r hr
      simp only [hr, hi1', List.drop_eq_getElem_cons hlt_nat, List.foldl_cons, hs', ↓reduceIte]

theorem load_spec (items : Slice Item) (shard : U32) :
    load items shard ⦃ r => r.val = loadOf items.val shard.val ⦄ := by
  refine WP.spec_mono (load_loop_spec items shard items.val.length 0#u64 0#usize (by simp)) ?_
  intro r hr
  simpa [loadOf] using hr

theorem lightest_loop_spec (items : Slice Item) (count : U32) :
    ∀ (k : Nat) (best shard : U32), shard.val + k = count.val → 1 ≤ shard.val →
      Lightest items.val shard.val best.val →
      lightest_loop items count best shard ⦃ r => Lightest items.val count.val r.val ⦄ := by
  intro k
  induction k with
  | zero =>
    intro best shard hk _ hbest
    rw [lightest_loop]
    have hnot : ¬ (shard < count) := by scalar_tac
    have heq : shard.val = count.val := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok]
    rwa [heq] at hbest
  | succ k ih =>
    intro best shard hk h1 hbest
    rw [lightest_loop]
    have hlt : shard < count := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ shard1, hshard1 ⟩
    have hs1 : shard1.val = shard.val + 1 := by scalar_tac
    step with load_spec as ⟨ a, ha ⟩
    step with load_spec as ⟨ b, hb ⟩
    obtain ⟨hb1, hb2, hb3, hb4⟩ := hbest
    split
    · rename_i hab
      have hab' : loadOf items.val shard1.val < loadOf items.val best.val := by
        rw [← ha, ← hb]; scalar_tac
      refine ih shard1 shard1 (by scalar_tac) (by scalar_tac) ⟨by scalar_tac, Nat.le_refl _, ?_, ?_⟩
      · intro s h0 hle
        by_cases hsame : s = shard1.val
        · rw [hsame]
        · exact Nat.le_of_lt (Nat.lt_of_lt_of_le hab' (hb3 s h0 (by scalar_tac)))
      · intro s h0 hsl
        exact Nat.lt_of_lt_of_le hab' (hb3 s h0 (by scalar_tac))
    · rename_i hab
      have hab' : loadOf items.val best.val ≤ loadOf items.val shard1.val := by
        rw [← ha, ← hb]; scalar_tac
      refine ih best shard1 (by scalar_tac) (by scalar_tac) ⟨hb1, by scalar_tac, ?_, hb4⟩
      intro s h0 hle
      by_cases hsame : s = shard1.val
      · rw [hsame]; exact hab'
      · exact hb3 s h0 (by scalar_tac)

theorem lightest_spec (items : Slice Item) (count : U32) (h : 1 ≤ count.val) :
    lightest items count ⦃ r => Lightest items.val count.val r.val ⦄ := by
  refine lightest_loop_spec items count (count.val - 1) 1#u32 1#u32 (by scalar_tac) (by simp) ?_
  refine ⟨by simp, by simp, ?_, ?_⟩
  · intro s h0 hle
    have : s = 1 := by scalar_tac
    simp [this]
  · intro s h0 hlt
    scalar_tac

/-- What the search knows after the first `i` items: nothing among them is without a shard, or the
heaviest of those. -/
def Found (items : List Item) (i best : Nat) : Prop :=
  (items.length ≤ best ∧ ∀ (j : Nat) (y : Item), j < i → items[j]? = some y → y.shard.val ≠ 0) ∨
  ∃ x, items[best]? = some x ∧ x.shard.val = 0 ∧
    ∀ (j : Nat) (y : Item), j < i → items[j]? = some y → y.shard.val = 0 → y.weight.val ≤ x.weight.val

theorem next_loop_spec (items : Slice Item) :
    ∀ (k : Nat) (best i : Usize), i.val + k = items.val.length → Found items.val i.val best.val →
      next_loop items best i ⦃ r => Found items.val items.val.length r.val ⦄ := by
  intro k
  induction k with
  | zero =>
    intro best i hi hfound
    rw [next_loop]
    have hnot : ¬ (i < Slice.len items) := by scalar_tac
    have heq : i.val = items.val.length := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok]
    rwa [heq] at hfound
  | succ k ih =>
    intro best i hi hfound
    rw [next_loop]
    have hlt : i < Slice.len items := by scalar_tac
    have hlt_nat : i.val < items.val.length := by scalar_tac
    have hget : items.val[i.val]? = some (items.val[i.val]'hlt_nat) := List.getElem?_eq_getElem hlt_nat
    simp only [hlt, ↓reduceIte, index_ok items i hlt_nat, bind_ok]
    have extend : ∀ (b : Usize), Found items.val (i.val + 1) b.val →
        (do let i3 ← i + 1#usize; next_loop items b i3) ⦃ r => Found items.val items.val.length r.val ⦄ := by
      intro b hb
      step as ⟨ i1, hi1 ⟩
      have hi1' : i1.val = i.val + 1 := by scalar_tac
      exact ih b i1 (by scalar_tac) (by rwa [hi1'])
    by_cases hs : (items.val[i.val]'hlt_nat).shard = 0#u32
    · have hs' : (items.val[i.val]'hlt_nat).shard.val = 0 := by rw [hs]; rfl
      by_cases hb : best >= Slice.len items
      · simp only [hs, hb, ↓reduceIte, bind_ok]
        refine extend i (Or.inr ⟨_, hget, hs', ?_⟩)
        intro j y hj hy hy0
        by_cases hji : j = i.val
        · subst hji
          rw [hget] at hy
          cases hy
          exact Nat.le_refl _
        · rcases hfound with ⟨_, hnone⟩ | ⟨x, hx, _, _⟩
          · exact absurd hy0 (hnone j y (by scalar_tac) hy)
          · have := (List.getElem?_eq_some_iff.mp hx).1
            scalar_tac
      · have hbest : best.val < items.val.length := by scalar_tac
        rcases hfound with ⟨hlen, _⟩ | ⟨x, hx, hx0, hmax⟩
        · scalar_tac
        · have hxe : items.val[best.val]'hbest = x := (List.getElem?_eq_some_iff.mp hx).2
          simp only [hs, hb, ↓reduceIte, index_ok items best hbest, bind_ok, hxe]
          by_cases hw : (items.val[i.val]'hlt_nat).weight > x.weight
          · simp only [hw, ↓reduceIte, bind_ok]
            refine extend i (Or.inr ⟨_, hget, hs', ?_⟩)
            intro j y hj hy hy0
            by_cases hji : j = i.val
            · subst hji
              rw [hget] at hy
              cases hy
              exact Nat.le_refl _
            · have := hmax j y (by scalar_tac) hy hy0
              scalar_tac
          · simp only [hw, ↓reduceIte, bind_ok]
            refine extend best (Or.inr ⟨x, hx, hx0, ?_⟩)
            intro j y hj hy hy0
            by_cases hji : j = i.val
            · subst hji
              rw [hget] at hy
              cases hy
              scalar_tac
            · exact hmax j y (by scalar_tac) hy hy0
    · have hs' : (items.val[i.val]'hlt_nat).shard.val ≠ 0 := by scalar_tac
      simp only [hs, ↓reduceIte, bind_ok]
      refine extend best ?_
      rcases hfound with ⟨hlen, hnone⟩ | ⟨x, hx, hx0, hmax⟩
      · refine Or.inl ⟨hlen, ?_⟩
        intro j y hj hy
        by_cases hji : j = i.val
        · subst hji
          rw [hget] at hy
          cases hy
          exact hs'
        · exact hnone j y (by scalar_tac) hy
      · refine Or.inr ⟨x, hx, hx0, ?_⟩
        intro j y hj hy hy0
        by_cases hji : j = i.val
        · subst hji
          rw [hget] at hy
          cases hy
          exact absurd hy0 hs'
        · exact hmax j y (by scalar_tac) hy hy0

/-- The search ends with an index past the end exactly when every item has a shard. -/
theorem next_spec (items : Slice Item) :
    next items ⦃ r => (items.val.length ≤ r.val ∧ ∀ x ∈ items.val, x.shard.val ≠ 0) ∨
      (r.val < items.val.length ∧ Heaviest items.val r.val) ⦄ := by
  unfold next
  refine WP.spec_mono (next_loop_spec items items.val.length (Slice.len items) 0#usize (by simp)
    (Or.inl ⟨by simp, by simp⟩)) ?_
  intro r hr
  rcases hr with ⟨hlen, hnone⟩ | ⟨x, hx, hx0, hmax⟩
  · refine Or.inl ⟨hlen, ?_⟩
    intro x hx
    obtain ⟨j, hj, hjx⟩ := List.mem_iff_getElem.mp hx
    exact hnone j x hj (by rw [List.getElem?_eq_getElem hj, hjx])
  · have hr' := (List.getElem?_eq_some_iff.mp hx).1
    refine Or.inr ⟨hr', x, hx, hx0, ?_⟩
    intro j y hy
    exact hmax j y (List.getElem?_eq_some_iff.mp hy).1 hy

theorem assign_loop0_spec :
    ∀ (k : Nat) (items : Slice Item) (i : Usize), i.val + k = items.val.length →
      assign_loop0 items i ⦃ r => r.val = items.val.take i.val ++ cleared (items.val.drop i.val) ⦄ := by
  intro k
  induction k with
  | zero =>
    intro items i hi
    rw [assign_loop0]
    have hnot : ¬ (i < Slice.len items) := by scalar_tac
    have hle : items.val.length ≤ i.val := by scalar_tac
    simp [hnot, cleared, List.drop_eq_nil_of_le hle, List.take_of_length_le hle]
  | succ k ih =>
    intro items i hi
    rw [assign_loop0]
    have hlt : i < Slice.len items := by scalar_tac
    have hlt_nat : i.val < items.val.length := by scalar_tac
    simp only [hlt, ↓reduceIte, Slice.index_mut_usize, index_ok items i hlt_nat]
    step as ⟨ i1, hi1 ⟩
    have hi1' : i1.val = i.val + 1 := by scalar_tac
    refine WP.spec_mono (ih _ i1 (by simp; scalar_tac)) ?_
    intro r hr
    rw [hr, hi1', Slice.set_val_eq, List.drop_set_of_lt (Nat.lt_succ_self _), List.take_add_one,
      List.take_set_of_le (Nat.le_refl _), List.getElem?_set_self hlt_nat, List.drop_eq_getElem_cons hlt_nat]
    simp only [cleared, Option.toList_some, List.map_cons, List.append_assoc, List.singleton_append]

theorem unowned_decreases (items : List Item) (i : Nat) (x y : Item) (hx : items[i]? = some x)
    (hx0 : x.shard.val = 0) (hy : y.shard.val ≠ 0) :
    (items.set i y).countP (fun z => z.shard.val = 0) + 1 = items.countP (fun z => z.shard.val = 0) := by
  obtain ⟨hi, hix⟩ := List.getElem?_eq_some_iff.mp hx
  have hpos : 0 < items.countP (fun z => z.shard.val = 0) :=
    List.countP_pos_iff.mpr ⟨x, hix ▸ List.getElem_mem hi, by simp [hx0]⟩
  rw [List.countP_set hi]
  simp only [hix, hx0, hy, decide_true, decide_false, ↓reduceIte]
  simp
  scalar_tac

theorem num_pos (size : MatrixSize) : 1 ≤ num size := by cases size <;> decide

theorem assign_loop1_spec (size : MatrixSize) :
    ∀ (k : Nat) (items : Slice Item) (left : Usize),
      items.val.countP (fun z => z.shard.val = 0) = k →
      ((items.val.length ≤ left.val ∧ ∀ x ∈ items.val, x.shard.val ≠ 0) ∨
        (left.val < items.val.length ∧ Heaviest items.val left.val)) →
      assign_loop1 items size left ⦃ r => Lpt (num size) items.val r.val ⦄ := by
  intro k
  induction k with
  | zero =>
    intro items left hk hleft
    rcases hleft with ⟨hlen, hall⟩ | ⟨_, x, hx, hx0, _⟩
    · rw [assign_loop1]
      have hnot : ¬ (left < Slice.len items) := by scalar_tac
      simp only [hnot, ↓reduceIte, WP.spec_ok]
      exact Lpt.done items.val hall
    · obtain ⟨hi, hix⟩ := List.getElem?_eq_some_iff.mp hx
      have := List.countP_eq_zero.mp hk x (hix ▸ List.getElem_mem hi)
      simp [hx0] at this
  | succ k ih =>
    intro items left hk hleft
    rcases hleft with ⟨hlen, hall⟩ | ⟨hlt_nat, hheavy⟩
    · rw [assign_loop1]
      have hnot : ¬ (left < Slice.len items) := by scalar_tac
      simp only [hnot, ↓reduceIte, WP.spec_ok]
      exact Lpt.done items.val hall
    · rw [assign_loop1]
      have hlt : left < Slice.len items := by scalar_tac
      simp only [hlt, ↓reduceIte]
      step with number_spec as ⟨ count, hcount ⟩
      step with lightest_spec items count (by rw [hcount]; exact num_pos size) as ⟨ shard, hshard ⟩
      have hget : items.val[left.val]? = some (items.val[left.val]'hlt_nat) :=
        List.getElem?_eq_getElem hlt_nat
      have hzero : (items.val[left.val]'hlt_nat).shard.val = 0 := by
        obtain ⟨x, hx, hx0, _⟩ := hheavy
        rw [hget] at hx
        cases hx
        exact hx0
      simp only [Slice.index_mut_usize, index_ok items left hlt_nat]
      have hne : shard.val ≠ 0 := Nat.ne_of_gt hshard.1
      have hcountP := unowned_decreases items.val left.val _
        { (items.val[left.val]'hlt_nat) with shard := shard } hget hzero hne
      step with next_spec as ⟨ left1, hleft1 ⟩
      refine WP.spec_mono (ih _ left1 ?_ hleft1) ?_
      · simp only [Slice.set_val_eq]
        scalar_tac
      · intro r hr
        simp only [Slice.set_val_eq] at hr
        rw [hcount] at hshard
        exact Lpt.step items.val r.val left.val _ shard hget hheavy hshard hr

/-- `assign` is longest processing time first from cleared items, whatever shards they had. -/
theorem assign_spec (items : Slice Item) (size : MatrixSize) :
    assign items size ⦃ r => Lpt (num size) (cleared items.val) r.val ⦄ := by
  unfold assign
  step with assign_loop0_spec items.val.length items 0#usize (by simp) as ⟨ items1, h1 ⟩
  have h1' : items1.val = cleared items.val := by simpa using h1
  step with next_spec as ⟨ left, hleft ⟩
  refine WP.spec_mono (assign_loop1_spec size _ items1 left rfl hleft) ?_
  intro r hr
  rwa [h1'] at hr

/-- The weights stay, and each item gets a shard from 1 to `count` or keeps the one it had. -/
theorem lpt_keeps_weights_and_range {count : Nat} {items result : List Item} (h : Lpt count items result)
    (hr : ∀ x ∈ items, x.shard.val ≤ count) :
    result.map (·.weight) = items.map (·.weight) ∧
      ∀ x ∈ result, 1 ≤ x.shard.val ∧ x.shard.val ≤ count := by
  induction h with
  | done items all =>
    exact ⟨rfl, fun x hx => ⟨Nat.pos_of_ne_zero (all x hx), hr x hx⟩⟩
  | step items result i x shard at_i _ lightest _ ih =>
    obtain ⟨hi, hix⟩ := List.getElem?_eq_some_iff.mp at_i
    have hrange : ∀ y ∈ items.set i { x with shard := shard }, y.shard.val ≤ count := by
      intro y hy
      rcases List.mem_or_eq_of_mem_set hy with h | h
      · exact hr y h
      · rw [h]; exact lightest.2.1
    obtain ⟨hw, hall⟩ := ih hrange
    refine ⟨?_, hall⟩
    rw [hw, List.map_set]
    refine List.ext_getElem (by simp) ?_
    intro j h1 h2
    by_cases hj : i = j
    · subst hj; simp [hix]
    · simp [hj]

/-- `everyItemHasOneShard`: every item keeps its weight and gets one of the shards `1..=size`. No
item is dropped, over all weights, all numbers of items and all earlier shards. -/
theorem assign_covers_every_item (items : Slice Item) (size : MatrixSize) :
    assign items size ⦃ r => r.val.map (·.weight) = items.val.map (·.weight) ∧
      ∀ x ∈ r.val, 1 ≤ x.shard.val ∧ x.shard.val ≤ num size ⦄ := by
  refine WP.spec_mono (assign_spec items size) ?_
  intro r hr
  have := lpt_keeps_weights_and_range hr (by
    intro x hx
    simp only [cleared, List.mem_map] at hx
    obtain ⟨y, _, rfl⟩ := hx
    simp)
  refine ⟨?_, this.2⟩
  rw [this.1]
  simp [cleared]

end MatrixPlan.Proofs
