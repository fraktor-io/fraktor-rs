import HeavyQueueGuard
/-
The two passes of `SmallestMailbox.Spec` keep `zeroFirst` and `lowestScore` of
`crates/fraktor-actor/specs/smallest_mailbox_routing.qnt`:

| `smallest_mailbox_routing.qnt` | theorem                    |
|--------------------------------|----------------------------|
| `zeroFirst`                    | `proposal_zero_first`      |
| `lowestScore`                  | `proposal_lowest_score`    |
| a closed routee scores 0       | `closed_scores_zero_spec`  |

`SmallestMailbox.Proofs` shows that the Rust score and scan step refine `score` and `offer`.
-/
import Mathlib.Tactic.Linarith
import SmallestMailbox.Spec

namespace SmallestMailbox.Selection

open SmallestMailbox.Spec

/-! ## Scores -/

/- Informal: a suspended load scores `big - 1 > 0`; otherwise both summands are non-negative. -/
theorem score_nonneg (l : Load) (deep : Bool) : 0 ≤ score l deep := by
  have hq : (0 : Int) ≤ l.queued := Int.natCast_nonneg _
  unfold score big
  split_ifs <;> linarith

/- Informal: a score is 0 exactly when the mailbox is closed, or open, not suspended, processing
no message and empty; the pass does not matter. -/
theorem score_eq_zero_iff (l : Load) (deep : Bool) :
    score l deep = 0 ↔
      (l.closed = true ∨ (l.suspended = false ∧ l.processing = false ∧ l.queued = 0)) := by
  have hq : (0 : Int) ≤ l.queued := Int.natCast_nonneg _
  constructor
  · intro h
    unfold score big at h
    split_ifs at h
    all_goals first
      | exact Or.inl ‹_›
      | linarith
      | exact Or.inr ⟨by simpa using ‹¬l.suspended = true›, by simpa using ‹¬l.processing = true›, ‹_›⟩
      | exact absurd (by exact_mod_cast (show (l.queued : Int) = 0 by linarith)) ‹¬l.queued = 0›
  · rintro (hc | ⟨hs, hp, hz⟩)
    · unfold score; simp [hc]
    · unfold score; simp [hs, hp, hz]

/- Informal: a closed mailbox scores 0, suspended or not, as the dead-letter mailbox a stopped
Pekko actor holds (#2671). -/
theorem closed_scores_zero_spec (l : Load) (deep : Bool) (h : l.closed = true) :
    score l deep = 0 :=
  (score_eq_zero_iff l deep).mpr (Or.inl h)

theorem deep_zero_iff (l : Load) : score l true = 0 ↔ score l false = 0 := by
  rw [score_eq_zero_iff, score_eq_zero_iff]

/- Informal: the second pass replaces the unknown `big - 3` of a mailbox with messages by its
count, which is not larger when the count is below `big - 3`; every other part is the same. -/
theorem deep_le_shallow (l : Load) (hq : (l.queued : Int) < big - 3) :
    score l true ≤ score l false := by
  unfold score big at *
  split_ifs <;> first | linarith | exact absurd rfl ‹¬(true = true)› | exact ‹False›.elim

/- Informal: a score is below `big` when the queued count is below `big - 3`. -/
theorem score_lt_big (l : Load) (deep : Bool) (hq : (l.queued : Int) < big - 3) :
    score l deep < big := by
  have hq0 : (0 : Int) ≤ l.queued := Int.natCast_nonneg _
  unfold score big at *
  split_ifs <;> linarith

/-! ## One pass -/

/-- One pass over the first `k` routees with scores `σ`. -/
def fold (σ : Nat → Int) (acc : Scan) (k : Nat) : Scan :=
  (List.range k).foldl (fun acc i => offer acc i (σ i)) acc

theorem fold_succ (σ : Nat → Int) (acc : Scan) (k : Nat) :
    fold σ acc (k + 1) = offer (fold σ acc k) k (σ k) := by
  simp [fold, List.range_succ, List.foldl_append]

/-- No routee before `k` scores 0. -/
def NoZeroBefore (σ : Nat → Int) (k : Nat) : Prop := ∀ j, j < k → σ j ≠ 0

/-- After `k` routees, the scan has hit the first zero, or it holds the lowest score so far:
the start's, or that of a routee it picked. -/
def Inv (σ : Nat → Int) (acc0 : Scan) (k : Nat) (f : Scan) : Prop :=
  (f.hit = true ∧ ∃ j : Nat, j < k ∧ f.pick = j ∧ σ j = 0 ∧ NoZeroBefore σ j) ∨
  (f.hit = false ∧ NoZeroBefore σ k ∧ 0 < f.score ∧ f.score ≤ acc0.score ∧
    (∀ j, j < k → f.score ≤ σ j) ∧
    ((f.score = acc0.score ∧ f.pick = acc0.pick) ∨ ∃ j : Nat, j < k ∧ f.pick = j ∧ f.score = σ j))

private theorem no_zero_succ (σ : Nat → Int) (k : Nat) (hnz : NoZeroBefore σ k) (hz : σ k ≠ 0) :
    NoZeroBefore σ (k + 1) := by
  intro j hj
  rcases Nat.lt_succ_iff_lt_or_eq.mp hj with hj | hj
  · exact hnz j hj
  · rw [hj]; exact hz

/- Informal: induction on `k`. A hit stays. Without a hit, a zero hits, a score not below the
best keeps it, and a lower one replaces it; each case keeps the bounds. -/
theorem fold_inv (σ : Nat → Int) (hσ : ∀ j, 0 ≤ σ j) (acc0 : Scan) (h0 : acc0.hit = false)
    (hs : 0 < acc0.score) : ∀ k, Inv σ acc0 k (fold σ acc0 k) := by
  intro k
  induction k with
  | zero =>
    right
    exact ⟨h0, fun j hj => absurd hj (Nat.not_lt_zero j), hs, le_refl _,
      fun j hj => absurd hj (Nat.not_lt_zero j), Or.inl ⟨rfl, rfl⟩⟩
  | succ k ih =>
    rw [fold_succ]
    rcases ih with ⟨hhit, j, hj, hpick, hzero, hbefore⟩ |
        ⟨hf, hnz, hpos, hle, hmin, hpick⟩
    · have hstay : offer (fold σ acc0 k) k (σ k) = fold σ acc0 k := by
        unfold offer; simp [hhit]
      rw [hstay]
      left
      exact ⟨hhit, j, Nat.lt_succ_of_lt hj, hpick, hzero, hbefore⟩
    · have hoff : offer (fold σ acc0 k) k (σ k) =
          (if σ k = 0 then { pick := (k : Int), score := 0, hit := true }
           else if σ k ≥ (fold σ acc0 k).score then fold σ acc0 k
           else { pick := (k : Int), score := σ k, hit := false }) := by
        unfold offer; simp [hf]
      rw [hoff]
      by_cases hz : σ k = 0
      · rw [if_pos hz]
        left
        exact ⟨rfl, k, Nat.lt_succ_self k, rfl, hz, hnz⟩
      · rw [if_neg hz]
        have hk : 0 < σ k := lt_of_le_of_ne (hσ k) (Ne.symm hz)
        have hnz' := no_zero_succ σ k hnz hz
        by_cases hge : σ k ≥ (fold σ acc0 k).score
        · rw [if_pos hge]
          right
          refine ⟨hf, hnz', hpos, hle, ?_, ?_⟩
          · intro j hj
            rcases Nat.lt_succ_iff_lt_or_eq.mp hj with hj | hj
            · exact hmin j hj
            · rw [hj]; exact hge
          · rcases hpick with hp | ⟨j, hj, hp, hsc⟩
            · exact Or.inl hp
            · exact Or.inr ⟨j, Nat.lt_succ_of_lt hj, hp, hsc⟩
        · rw [if_neg hge]
          have hlt : σ k < (fold σ acc0 k).score := lt_of_not_ge hge
          right
          refine ⟨rfl, hnz', hk, le_trans (le_of_lt hlt) hle, ?_,
            Or.inr ⟨k, Nat.lt_succ_self k, rfl, rfl⟩⟩
          intro j hj
          rcases Nat.lt_succ_iff_lt_or_eq.mp hj with hj | hj
          · exact le_trans (le_of_lt hlt) (hmin j hj)
          · rw [hj]

/-! ## The first zero -/

/-- The fold of `firstZero` over the first `k` routees with first-pass scores `σ`. -/
def zeroFold (σ : Nat → Int) (k : Nat) : Int :=
  (List.range k).foldl (fun found i => if found < 0 ∧ σ i = 0 then i else found) (-1)

theorem zeroFold_succ (σ : Nat → Int) (k : Nat) :
    zeroFold σ (k + 1) = (if zeroFold σ k < 0 ∧ σ k = 0 then (k : Int) else zeroFold σ k) := by
  unfold zeroFold
  rw [List.range_succ, List.foldl_append]
  rfl

/- Informal: induction on `k`; the fold keeps -1 until the first zero, then keeps its index. -/
theorem zeroFold_inv (σ : Nat → Int) : ∀ k,
    (zeroFold σ k = -1 ∧ NoZeroBefore σ k) ∨
    (∃ j : Nat, j < k ∧ zeroFold σ k = j ∧ σ j = 0 ∧ NoZeroBefore σ j) := by
  intro k
  induction k with
  | zero => exact Or.inl ⟨by simp [zeroFold], fun j hj => absurd hj (Nat.not_lt_zero j)⟩
  | succ k ih =>
    rw [zeroFold_succ]
    rcases ih with ⟨hneg, hnz⟩ | ⟨j, hj, hz, hσ, hbefore⟩
    · by_cases hk : σ k = 0
      · right
        refine ⟨k, Nat.lt_succ_self k, ?_, hk, hnz⟩
        rw [if_pos ⟨by rw [hneg]; norm_num, hk⟩]
      · left
        rw [if_neg (fun h => hk h.2)]
        exact ⟨hneg, no_zero_succ σ k hnz hk⟩
    · right
      have hnn : ¬ zeroFold σ k < 0 := by rw [hz]; exact not_lt.mpr (Int.natCast_nonneg j)
      refine ⟨j, Nat.lt_succ_of_lt hj, ?_, hσ, hbefore⟩
      rw [if_neg (fun h => hnn h.1), hz]

/-! ## The two passes -/

/- Informal: two first zeros are the same routee, since each sees no zero before it. -/
private theorem least_unique (σ : Nat → Int) (i j : Nat) (hi : σ i = 0) (hbi : NoZeroBefore σ i)
    (hj : σ j = 0) (hbj : NoZeroBefore σ j) : i = j := by
  rcases lt_trichotomy i j with h | h | h
  · exact absurd hi (hbj i h)
  · exact h
  · exact absurd hj (hbi j h)

private theorem start_ok : start.hit = false ∧ 0 < start.score := by
  unfold start big; exact ⟨rfl, by norm_num⟩

/- Informal: the first pass hits exactly when a routee scores 0, at the first such routee, which is
`firstZero`; the second pass only runs without a hit. -/
theorem proposal_zero_first (ls : List Load) : ZeroFirst ls (proposal ls).pick := by
  let σ0 : Nat → Int := fun i => score (ls.getD i noLoad) false
  have hfirst := fold_inv σ0 (fun _ => score_nonneg _ _) start start_ok.1 start_ok.2 ls.length
  have hz := zeroFold_inv σ0 ls.length
  have hpass : pass ls false start = fold σ0 start ls.length := rfl
  have hzero : firstZero ls = zeroFold σ0 ls.length := rfl
  simp only [ZeroFirst, proposal]
  rw [hpass, hzero]
  rcases hfirst with ⟨hhit, j, hj, hpick, hσ, hbefore⟩ | ⟨hf, hnz, _⟩
  · rw [if_pos hhit]
    right
    rcases hz with ⟨_, hnz⟩ | ⟨j', _, hz', hσ', hbefore'⟩
    · exact absurd hσ (hnz j hj)
    · rw [hpick, hz', least_unique σ0 j j' hσ hbefore hσ' hbefore']
  · left
    rcases hz with ⟨hneg, _⟩ | ⟨j', hj', _, hσ', _⟩
    · rw [hneg]; norm_num
    · exact absurd hσ' (hnz j' hj')

/- Informal: without a zero, the first pass ends with the lowest shallow score `c` at its pick
(or the start's `big`), and the second pass with the lowest of `c` and the deep scores. When the
second pass keeps the first pick, its deep score is at most its shallow score `c`, the lowest. The
start's pick of -1 cannot survive a non-empty list, whose scores are below `big`. -/
theorem proposal_lowest_score (ls : List Load) (hne : ls ≠ [])
    (hq : ∀ i, i < ls.length → ((ls.getD i noLoad).queued : Int) < big - 3)
    (hnozero : firstZero ls < 0) :
    0 ≤ (proposal ls).pick ∧ LowestScore ls (proposal ls).pick.toNat := by
  let σ0 : Nat → Int := fun i => score (ls.getD i noLoad) false
  let σ1 : Nat → Int := fun i => score (ls.getD i noLoad) true
  have hpass0 : pass ls false start = fold σ0 start ls.length := rfl
  have hzero : firstZero ls = zeroFold σ0 ls.length := rfl
  have hlen : 0 < ls.length := by
    cases ls with
    | nil => exact absurd rfl hne
    | cons _ _ => simp
  rcases fold_inv σ0 (fun _ => score_nonneg _ _) start start_ok.1 start_ok.2 ls.length with
      ⟨_, j, hj, _, hσ, _⟩ | ⟨hf, hnz0, hpos0, _, _, hpick0⟩
  · rcases zeroFold_inv σ0 ls.length with ⟨_, hnz⟩ | ⟨j', _, hz', _, _⟩
    · exact absurd hσ (hnz j hj)
    · rw [hzero, hz'] at hnozero; exact absurd hnozero (not_lt.mpr (Int.natCast_nonneg j'))
  have hnz1 : NoZeroBefore σ1 ls.length := fun j hj h => hnz0 j hj ((deep_zero_iff _).mp h)
  have hpass1 : pass ls true (fold σ0 start ls.length) =
      fold σ1 (fold σ0 start ls.length) ls.length := rfl
  have hprop : proposal ls = fold σ1 (fold σ0 start ls.length) ls.length := by
    simp only [proposal]
    rw [hpass0, if_neg (by simp [hf])]
    exact hpass1
  rw [hprop]
  unfold LowestScore
  rcases fold_inv σ1 (fun _ => score_nonneg _ _) (fold σ0 start ls.length) hf hpos0 ls.length with
      ⟨_, j, hj, _, hσ, _⟩ | ⟨_, _, _, _, hmin1, hpick1⟩
  · exact absurd hσ (hnz1 j hj)
  have hlt : ∀ i, i < ls.length → σ1 i < big := fun i hi => score_lt_big _ _ (hq i hi)
  rcases hpick1 with ⟨hsc, hp⟩ | ⟨j, hj, hp, hsc⟩
  · rcases hpick0 with ⟨hsc0, _⟩ | ⟨j, hj, hp0, hsc0⟩
    · exfalso
      have hb : big ≤ σ1 0 :=
        calc big = start.score := rfl
          _ = (fold σ0 start ls.length).score := hsc0.symm
          _ = (fold σ1 (fold σ0 start ls.length) ls.length).score := hsc.symm
          _ ≤ σ1 0 := hmin1 0 hlen
      have := hlt 0 hlen
      linarith
    · rw [hp, hp0]
      refine ⟨Int.natCast_nonneg j, Or.inr ⟨by simpa using hj, ?_⟩⟩
      intro i hi
      simp only [Int.toNat_natCast]
      calc σ1 j ≤ σ0 j := deep_le_shallow _ (hq j hj)
        _ = (fold σ0 start ls.length).score := hsc0.symm
        _ = (fold σ1 (fold σ0 start ls.length) ls.length).score := hsc.symm
        _ ≤ σ1 i := hmin1 i hi
  · rw [hp]
    refine ⟨Int.natCast_nonneg j, Or.inr ⟨by simpa using hj, ?_⟩⟩
    intro i hi
    simp only [Int.toNat_natCast]
    have := hmin1 i hi
    rw [hsc] at this
    exact this

end SmallestMailbox.Selection
