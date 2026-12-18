import QuintShards.Funs

/-
tools/xtask/specs/quint_shards_balance.qnt (#1065): the balance of a split by measured weights.
The definitions below are the Quint operators over `Nat` with the `u64` cap of the Rust, and the
refinements show that `tools/quint-shards-domain/src/domain/shard_balance.rs` computes them.

| Theorem | Quint |
|---|---|
| `total_weight_refines`, `max_weight_refines` | `totals` (the report's `total` and `wMax`) |
| `is_outlier_iff`, `outlier_count_refines` | `outliersExact` |
| `ceil_div_spec`, `balanced_share_refines`, `wall_floor_refines` | `ceilDiv`, `floorOf`, `floorBounds` |
| `effective_shards_refines`, `k_eff_pos` | `kEffOf`, `kEffInRange` |
| `over_sharded_iff` | `overShardedExact` |
| `settles_iff_at_least_k_eff` | `settlesAtKEff`, `kEffIsMinimal` |
| `empty_weights`, `zero_max_k_eff`, `single_item` | the edge cases |

Every refinement is a total `⦃ ⦄` triple, so each function returns `ok` on every input, zero
shards, zero workers and capped sums included: no overflow, no division by zero, no panic. The
results are functions of the inputs alone, so the report is deterministic.
-/
namespace QuintShards.Balance

open Aeneas Aeneas.Std Result quint_shards_domain

/-! ## The operators over `Nat` -/

/-- The weights as the Quint integers. -/
def nats (ws : List U64) : List Nat := ws.map (·.val)

def capAdd (a b : Nat) : Nat := min (a + b) (2 ^ 64 - 1)

def capMul (a b : Nat) : Nat := min (a * b) (2 ^ 64 - 1)

/-- `n / d` rounded up; a divisor of 0 counts as 1. -/
def ceilDiv (n d : Nat) : Nat := if n = 0 then 0 else if d = 0 then n else (n - 1) / d + 1

def totalOf (ws : List Nat) : Nat := ws.foldl capAdd 0

def maxOf (ws : List Nat) : Nat := ws.foldl max 0

/-- How many weights exceed `budget`. -/
def outliersOf (budget : Nat) : List Nat → Nat
  | [] => 0
  | w :: ws => (if budget < w then 1 else 0) + outliersOf budget ws

def shareOf (ws : List Nat) (k w : Nat) : Nat := ceilDiv (totalOf ws) (capMul k w)

def floorOf (ws : List Nat) (k w : Nat) : Nat := max (maxOf ws) (shareOf ws k w)

def kEffOf (ws : List Nat) (w : Nat) : Nat :=
  if maxOf ws = 0 then 1
  else if ceilDiv (totalOf ws) (capMul (maxOf ws) w) = 0 then 1
  else ceilDiv (totalOf ws) (capMul (maxOf ws) w)

/-! ## Refinements -/

theorem max_val : (core.num.U64.MAX).val = 2 ^ 64 - 1 := by simp [core.num.U64.MAX]; decide

theorem add_capped_spec (a b : U64) :
    domain.shard_balance.add_capped a b ⦃ r => r.val = capAdd a.val b.val ⦄ := by
  unfold domain.shard_balance.add_capped capAdd
  have hmax := max_val
  step as ⟨ i, hi ⟩
  split
  · rename_i hgt
    simp only [WP.spec_ok]
    scalar_tac
  · rename_i hle
    step as ⟨ s, hs ⟩
    scalar_tac

theorem mul_capped_spec (a b : U64) :
    domain.shard_balance.mul_capped a b ⦃ r => r.val = capMul a.val b.val ⦄ := by
  unfold domain.shard_balance.mul_capped capMul
  have hmax := max_val
  split
  · rename_i ha
    have h0 : a.val = 0 := by scalar_tac
    simp [h0]
  · rename_i ha
    have hpos : 0 < a.val := by scalar_tac
    step as ⟨ q, hq ⟩
    have hr : U64.rMax = 2 ^ 64 - 1 := by decide
    rw [hr] at hq
    split
    · rename_i hgt
      simp only [WP.spec_ok]
      have hlt : (2 ^ 64 - 1) / a.val < b.val := by rw [← hq]; scalar_tac
      have hover : 2 ^ 64 - 1 < b.val * a.val := (Nat.div_lt_iff_lt_mul hpos).mp hlt
      rw [hmax, Nat.mul_comm a.val b.val]
      exact (Nat.min_eq_right (Nat.le_of_lt hover)).symm
    · rename_i hle
      have hle' : b.val ≤ (2 ^ 64 - 1) / a.val := by rw [← hq]; scalar_tac
      have hfit : b.val * a.val ≤ 2 ^ 64 - 1 := (Nat.le_div_iff_mul_le hpos).mp hle'
      have hfit' : a.val * b.val ≤ 2 ^ 64 - 1 := by rw [Nat.mul_comm]; exact hfit
      step as ⟨ p, hp ⟩
      rw [hp]
      exact (Nat.min_eq_left hfit').symm

theorem at_least_one_spec (d : U64) :
    domain.shard_balance.at_least_one d ⦃ r => r.val = (if d.val = 0 then 1 else d.val) ⦄ := by
  unfold domain.shard_balance.at_least_one
  by_cases h : d = 0#u64
  · simp [h]
  · have h0 : d.val ≠ 0 := by scalar_tac
    simp [h, h0]

theorem ceil_div_spec (n d : U64) :
    domain.shard_balance.ceil_div n d ⦃ r => r.val = ceilDiv n.val d.val ⦄ := by
  unfold domain.shard_balance.ceil_div
  by_cases hn : n = 0#u64
  · simp [hn, ceilDiv]
  · have hn' : n.val ≠ 0 := by scalar_tac
    simp only [hn, ↓reduceIte]
    step as ⟨ m, hm ⟩
    have hm' : m.val = n.val - 1 := by scalar_tac
    step with at_least_one_spec as ⟨ e, he ⟩
    have he0 : e.val ≠ 0 := by
      by_cases hd : d.val = 0 <;> simp [hd] at he <;> scalar_tac
    step as ⟨ q, hq ⟩
    have hqm : q.val ≤ m.val := by rw [hq]; exact Nat.div_le_self _ _
    step as ⟨ r, hr ⟩
    have hr' : r.val = q.val + 1 := by scalar_tac
    by_cases hd : d.val = 0
    · rw [ite_eq_left hd] at he
      rw [ceilDiv, ite_eq_right hn', ite_eq_left hd, hr', hq, he, Nat.div_one, hm']
      scalar_tac
    · rw [ite_eq_right hd] at he
      rw [ceilDiv, ite_eq_right hn', ite_eq_right hd, hr', hq, he, hm']

theorem total_weight_loop_spec (ws : Slice U64) :
    ∀ (k : Nat) (acc : U64) (i : Usize), i.val + k = ws.val.length →
      domain.shard_balance.total_weight_loop ws acc i ⦃ r =>
        r.val = (nats (ws.val.drop i.val)).foldl capAdd acc.val ⦄ := by
  intro k
  induction k with
  | zero =>
    intro acc i hi
    rw [domain.shard_balance.total_weight_loop]
    have hnot : ¬ (i < Slice.len ws) := by scalar_tac
    have hdrop : ws.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [hnot, hdrop, nats]
  | succ k ih =>
    intro acc i hi
    rw [domain.shard_balance.total_weight_loop]
    have hlt : i < Slice.len ws := by scalar_tac
    have hlt_nat : i.val < ws.val.length := by scalar_tac
    have hidx : Slice.index_usize ws i = ok (ws.val[i.val]'hlt_nat) := by
      simp [Slice.index_usize, hlt_nat]
    simp only [hlt, ↓reduceIte, hidx, bind_ok]
    step with add_capped_spec as ⟨ t, ht ⟩
    step as ⟨ i1, hi1 ⟩
    have hi1' : i1.val = i.val + 1 := by scalar_tac
    refine WP.spec_mono (ih t i1 (by scalar_tac)) ?_
    intro r hr
    simp only [hr, hi1', ht, List.drop_eq_getElem_cons hlt_nat, nats, List.map_cons, List.foldl_cons]

theorem total_weight_refines (ws : Slice U64) :
    domain.shard_balance.total_weight ws ⦃ r => r.val = totalOf (nats ws.val) ⦄ := by
  unfold domain.shard_balance.total_weight
  refine WP.spec_mono (total_weight_loop_spec ws ws.val.length 0#u64 0#usize (by simp)) ?_
  intro r hr
  simpa [totalOf] using hr

theorem max_weight_loop_spec (ws : Slice U64) :
    ∀ (k : Nat) (acc : U64) (i : Usize), i.val + k = ws.val.length →
      domain.shard_balance.max_weight_loop ws acc i ⦃ r =>
        r.val = (nats (ws.val.drop i.val)).foldl max acc.val ⦄ := by
  intro k
  induction k with
  | zero =>
    intro acc i hi
    rw [domain.shard_balance.max_weight_loop]
    have hnot : ¬ (i < Slice.len ws) := by scalar_tac
    have hdrop : ws.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [hnot, hdrop, nats]
  | succ k ih =>
    intro acc i hi
    rw [domain.shard_balance.max_weight_loop]
    have hlt : i < Slice.len ws := by scalar_tac
    have hlt_nat : i.val < ws.val.length := by scalar_tac
    have hidx : Slice.index_usize ws i = ok (ws.val[i.val]'hlt_nat) := by
      simp [Slice.index_usize, hlt_nat]
    simp only [hlt, ↓reduceIte, hidx, bind_ok]
    by_cases hgt : ws.val[i.val]'hlt_nat > acc
    · simp only [hgt, ↓reduceIte, bind_ok]
      step as ⟨ i1, hi1 ⟩
      have hi1' : i1.val = i.val + 1 := by scalar_tac
      refine WP.spec_mono (ih _ i1 (by scalar_tac)) ?_
      intro r hr
      have hmx : max acc.val (ws.val[i.val]'hlt_nat).val = (ws.val[i.val]'hlt_nat).val := by scalar_tac
      simp only [hr, hi1', List.drop_eq_getElem_cons hlt_nat, nats, List.map_cons, List.foldl_cons, hmx]
    · simp only [hgt, ↓reduceIte, bind_ok]
      step as ⟨ i1, hi1 ⟩
      have hi1' : i1.val = i.val + 1 := by scalar_tac
      refine WP.spec_mono (ih _ i1 (by scalar_tac)) ?_
      intro r hr
      have hmx : max acc.val (ws.val[i.val]'hlt_nat).val = acc.val := by scalar_tac
      simp only [hr, hi1', List.drop_eq_getElem_cons hlt_nat, nats, List.map_cons, List.foldl_cons, hmx]

theorem max_weight_refines (ws : Slice U64) :
    domain.shard_balance.max_weight ws ⦃ r => r.val = maxOf (nats ws.val) ⦄ := by
  unfold domain.shard_balance.max_weight
  refine WP.spec_mono (max_weight_loop_spec ws ws.val.length 0#u64 0#usize (by simp)) ?_
  intro r hr
  simpa [maxOf] using hr

/-- `outliersExact`, one item: an item is an outlier exactly when it exceeds the budget. -/
theorem is_outlier_iff (weight budget : U64) :
    domain.shard_balance.is_outlier weight budget ⦃ b => (b = true ↔ budget.val < weight.val) ⦄ := by
  unfold domain.shard_balance.is_outlier
  simp only [WP.spec_ok, decide_eq_true_eq]
  constructor <;> intro h <;> scalar_tac

theorem outlier_count_loop_spec (ws : Slice U64) (budget : U64) :
    ∀ (k : Nat) (count : Usize) (i : Usize), i.val + k = ws.val.length → count.val ≤ i.val →
      domain.shard_balance.outlier_count_loop ws budget count i ⦃ r =>
        r.val = count.val + outliersOf budget.val (nats (ws.val.drop i.val)) ⦄ := by
  intro k
  induction k with
  | zero =>
    intro count i hi hc
    rw [domain.shard_balance.outlier_count_loop]
    have hnot : ¬ (i < Slice.len ws) := by scalar_tac
    have hdrop : ws.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [hnot, hdrop, nats, outliersOf]
  | succ k ih =>
    intro count i hi hc
    rw [domain.shard_balance.outlier_count_loop]
    have hlt : i < Slice.len ws := by scalar_tac
    have hlt_nat : i.val < ws.val.length := by scalar_tac
    have hidx : Slice.index_usize ws i = ok (ws.val[i.val]'hlt_nat) := by
      simp [Slice.index_usize, hlt_nat]
    simp only [hlt, ↓reduceIte, hidx, bind_ok, domain.shard_balance.is_outlier]
    by_cases hgt : ws.val[i.val]'hlt_nat > budget
    · have hgt' : budget.val < (ws.val[i.val]'hlt_nat).val := by scalar_tac
      simp only [decide_eq_true_eq, hgt, ↓reduceIte]
      step as ⟨ c1, hc1 ⟩
      have hc1' : c1.val = count.val + 1 := by scalar_tac
      step as ⟨ i1, hi1 ⟩
      have hi1' : i1.val = i.val + 1 := by scalar_tac
      refine WP.spec_mono (ih c1 i1 (by scalar_tac) (by scalar_tac)) ?_
      intro r hr
      simp only [hr, hi1', hc1', List.drop_eq_getElem_cons hlt_nat, nats, List.map_cons, outliersOf, ite_eq_left hgt']
      scalar_tac
    · have hle' : ¬ budget.val < (ws.val[i.val]'hlt_nat).val := by scalar_tac
      simp only [decide_eq_true_eq, hgt, ↓reduceIte, bind_ok]
      step as ⟨ i1, hi1 ⟩
      have hi1' : i1.val = i.val + 1 := by scalar_tac
      refine WP.spec_mono (ih count i1 (by scalar_tac) (by scalar_tac)) ?_
      intro r hr
      simp only [hr, hi1', List.drop_eq_getElem_cons hlt_nat, nats, List.map_cons, outliersOf, ite_eq_right hle']
      scalar_tac

/-- `outliersExact`: the count is the number of weights above the budget. -/
theorem outlier_count_refines (ws : Slice U64) (budget : U64) :
    domain.shard_balance.outlier_count ws budget ⦃ r => r.val = outliersOf budget.val (nats ws.val) ⦄ := by
  unfold domain.shard_balance.outlier_count
  refine WP.spec_mono
    (outlier_count_loop_spec ws budget ws.val.length 0#usize 0#usize (by simp) (by simp)) ?_
  intro r hr
  simpa using hr

theorem balanced_share_refines (ws : Slice U64) (k w : U64) :
    domain.shard_balance.balanced_share ws k w ⦃ r => r.val = shareOf (nats ws.val) k.val w.val ⦄ := by
  unfold domain.shard_balance.balanced_share
  step with total_weight_refines as ⟨ t, ht ⟩
  step with mul_capped_spec as ⟨ s, hs ⟩
  refine WP.spec_mono (ceil_div_spec t s) ?_
  intro r hr
  rw [hr, ht, hs, shareOf]

theorem wall_floor_refines (ws : Slice U64) (k w : U64) :
    domain.shard_balance.wall_floor ws k w ⦃ r => r.val = floorOf (nats ws.val) k.val w.val ⦄ := by
  unfold domain.shard_balance.wall_floor floorOf
  step with max_weight_refines as ⟨ m, hm ⟩
  step with balanced_share_refines as ⟨ s, hs ⟩
  split
  · rename_i hgt
    simp only [WP.spec_ok]
    scalar_tac
  · rename_i hle
    simp only [WP.spec_ok]
    scalar_tac

theorem effective_shards_refines (ws : Slice U64) (w : U64) :
    domain.shard_balance.effective_shards ws w ⦃ r => r.val = kEffOf (nats ws.val) w.val ⦄ := by
  unfold domain.shard_balance.effective_shards
  step with max_weight_refines as ⟨ m, hm ⟩
  split
  · rename_i h0
    have hm0 : m.val = 0 := by scalar_tac
    simp only [WP.spec_ok]
    rw [kEffOf, ← hm]
    simp [hm0]
  · rename_i h0
    have hm0 : m.val ≠ 0 := by scalar_tac
    step with total_weight_refines as ⟨ t, ht ⟩
    step with mul_capped_spec as ⟨ p, hp ⟩
    step with ceil_div_spec as ⟨ s, hs ⟩
    split
    · rename_i hs0
      have hs0' : s.val = 0 := by scalar_tac
      simp only [WP.spec_ok]
      rw [kEffOf, ← hm, ← ht, ← hp, ← hs]
      simp [hm0, hs0']
    · rename_i hs0
      have hs0' : s.val ≠ 0 := by scalar_tac
      simp only [WP.spec_ok]
      rw [kEffOf, ← hm, ← ht, ← hp, ← hs]
      simp [hm0, hs0']

/-- `overShardedExact`: a split is over-sharded exactly when it has more shards than `k_eff`. -/
theorem over_sharded_iff (ws : Slice U64) (k w : U64) :
    domain.shard_balance.over_sharded ws k w ⦃ b => (b = true ↔ kEffOf (nats ws.val) w.val < k.val) ⦄ := by
  unfold domain.shard_balance.over_sharded
  step with effective_shards_refines as ⟨ e, he ⟩
  simp only [decide_eq_true_eq]
  rw [← he]
  constructor <;> intro h <;> scalar_tac

/-! ## The invariants of quint_shards_balance.qnt -/

/-- `kEffInRange`: `k_eff` is at least 1. -/
theorem k_eff_pos (ws : List Nat) (w : Nat) : 1 ≤ kEffOf ws w := by
  unfold kEffOf
  split
  · exact Nat.le_refl 1
  · split
    · exact Nat.le_refl 1
    · rename_i _ hs
      exact Nat.pos_of_ne_zero hs

theorem ceilDiv_le_iff (t d m : Nat) (hd : 0 < d) : ceilDiv t d ≤ m ↔ t ≤ m * d := by
  unfold ceilDiv
  by_cases ht : t = 0
  · simp [ht]
  · have hd' : d ≠ 0 := by intro h; rw [h] at hd; exact Nat.lt_irrefl 0 hd
    rw [ite_eq_right ht, ite_eq_right hd', Nat.add_one_le_iff, Nat.div_lt_iff_lt_mul hd]
    generalize m * d = p
    constructor <;> intro h <;> scalar_tac

/-- Without the cap: `k` shards bring the balanced share down to the heaviest item exactly when
`k` is at least `ceil(total / (w_max * workers))`. -/
theorem settles_iff (t k m w : Nat) (hk : 0 < k) (hm : 0 < m) (hw : 0 < w) :
    ceilDiv t (k * w) ≤ m ↔ ceilDiv t (m * w) ≤ k := by
  rw [ceilDiv_le_iff t (k * w) m (Nat.mul_pos hk hw), ceilDiv_le_iff t (m * w) k (Nat.mul_pos hm hw),
    Nat.mul_left_comm]

/-- `settlesAtKEff` and `kEffIsMinimal`: while the products fit in `u64`, the floor of `k` shards
is the heaviest item exactly when `k ≥ k_eff`. Past `k_eff` another shard cannot lower the floor,
and below it the balanced share is still above the heaviest item. -/
theorem settles_iff_at_least_k_eff (ws : List Nat) (k w : Nat) (hk : 0 < k) (hw : 0 < w)
    (hm : 0 < maxOf ws) (hkw : k * w ≤ 2 ^ 64 - 1) (hmw : maxOf ws * w ≤ 2 ^ 64 - 1) :
    shareOf ws k w ≤ maxOf ws ↔ kEffOf ws w ≤ k := by
  have hm0 : maxOf ws ≠ 0 := by intro h; rw [h] at hm; exact Nat.lt_irrefl 0 hm
  unfold shareOf kEffOf capMul
  rw [Nat.min_eq_left hkw, Nat.min_eq_left hmw, ite_eq_right hm0, settles_iff (totalOf ws) k (maxOf ws) w hk hm hw]
  by_cases hs : ceilDiv (totalOf ws) (maxOf ws * w) = 0
  · rw [ite_eq_left hs, hs]
    exact ⟨fun _ => hk, fun _ => Nat.zero_le k⟩
  · rw [ite_eq_right hs]

/-! ## Edge cases -/

/-- No weights: nothing is an outlier, the floor is the empty share, and one shard is enough. -/
theorem empty_weights (budget w : Nat) :
    totalOf [] = 0 ∧ maxOf [] = 0 ∧ outliersOf budget [] = 0 ∧ kEffOf [] w = 1 := by
  simp [totalOf, maxOf, outliersOf, kEffOf]

/-- All weights 0: one shard is enough. -/
theorem zero_max_k_eff (ws : List Nat) (w : Nat) (h : maxOf ws = 0) : kEffOf ws w = 1 := by
  unfold kEffOf
  rw [ite_eq_left h]

/-- One item: it is the heaviest, the total, and an outlier exactly when it exceeds the budget. -/
theorem single_item (x budget : Nat) (hx : x ≤ 2 ^ 64 - 1) :
    maxOf [x] = x ∧ totalOf [x] = x ∧ outliersOf budget [x] = (if budget < x then 1 else 0) := by
  refine ⟨?_, ?_, ?_⟩
  · simp only [maxOf, List.foldl_cons, List.foldl_nil]
    exact Nat.max_eq_right (Nat.zero_le x)
  · simp only [totalOf, capAdd, List.foldl_cons, List.foldl_nil, Nat.zero_add]
    exact Nat.min_eq_left hx
  · simp only [outliersOf, Nat.add_zero]

end QuintShards.Balance
